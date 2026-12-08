use std::collections::HashMap;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use clap::{Parser, Subcommand};
use rhcs::cluster::{ClusterNode, ConfigPayload, SlotRange, SLOT_COUNT};
use rhcs::resp::{self, Reply};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Parser)]
#[command(version, about = "Administer an explicitly configured KVD cluster")]
struct Args {
    #[arg(long, global = true)]
    user: Option<String>,
    #[arg(long, global = true)]
    pass: Option<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Create {
        #[arg(required = true)]
        nodes: Vec<String>,
    },
    Reshard {
        #[arg(long, default_value = "127.0.0.1:6379")]
        seed: String,
        #[arg(long)]
        from: String,
        #[arg(long)]
        to: String,
        #[arg(long)]
        slots: usize,
    },
    Check {
        #[arg(long, default_value = "127.0.0.1:6379")]
        seed: String,
    },
}

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("kvd-cluster: {error}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), String> {
    let args = Args::parse();
    let auth = args
        .pass
        .map(|password| (args.user.unwrap_or_else(|| "default".into()), password));
    match args.command {
        Command::Create { nodes } => create_cluster(&nodes, auth.as_ref()).await,
        Command::Reshard {
            seed,
            from,
            to,
            slots,
        } => reshard(&seed, &from, &to, slots, auth.as_ref()).await,
        Command::Check { seed } => check_cluster(&seed, auth.as_ref()).await,
    }
}

struct Client {
    stream: TcpStream,
    buffer: BytesMut,
}

impl Client {
    async fn connect(address: &str, auth: Option<&(String, String)>) -> Result<Self, String> {
        let stream = tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(address))
            .await
            .map_err(|_| format!("connection to {address} timed out"))?
            .map_err(|error| format!("connection to {address} failed: {error}"))?;
        let mut client = Self {
            stream,
            buffer: BytesMut::new(),
        };
        if let Some((username, password)) = auth {
            client
                .command(&[b"AUTH", username.as_bytes(), password.as_bytes()])
                .await?;
        }
        Ok(client)
    }

    async fn command(&mut self, args: &[&[u8]]) -> Result<Reply, String> {
        let mut request = BytesMut::new();
        resp::encode_command(&mut request, args);
        tokio::time::timeout(Duration::from_secs(30), self.stream.write_all(&request))
            .await
            .map_err(|_| "command write timed out".to_string())?
            .map_err(|error| format!("command write failed: {error}"))?;
        match self.read_reply().await? {
            Reply::Error(error) => Err(error),
            reply => Ok(reply),
        }
    }

    async fn pipeline(&mut self, commands: &[Vec<Bytes>]) -> Result<Vec<Reply>, String> {
        let mut request = BytesMut::new();
        for command in commands {
            let args = command.iter().map(|arg| arg.as_ref()).collect::<Vec<_>>();
            resp::encode_command(&mut request, &args);
        }
        tokio::time::timeout(Duration::from_secs(30), self.stream.write_all(&request))
            .await
            .map_err(|_| "command write timed out".to_string())?
            .map_err(|error| format!("command write failed: {error}"))?;
        let mut replies = Vec::with_capacity(commands.len());
        for _ in commands {
            replies.push(self.read_reply().await?);
        }
        Ok(replies)
    }

    async fn read_reply(&mut self) -> Result<Reply, String> {
        loop {
            if let Some(reply) =
                resp::parse_reply(&mut self.buffer).map_err(|_| "invalid RESP reply")?
            {
                return Ok(reply);
            }
            let read = tokio::time::timeout(
                Duration::from_secs(30),
                self.stream.read_buf(&mut self.buffer),
            )
            .await
            .map_err(|_| "command read timed out".to_string())?
            .map_err(|error| format!("command read failed: {error}"))?;
            if read == 0 {
                return Err("server closed the connection".into());
            }
        }
    }

    async fn cluster_text(&mut self, subcommand: &[u8]) -> Result<String, String> {
        match self.command(&[b"CLUSTER", subcommand]).await? {
            Reply::Bulk(Some(value)) => {
                String::from_utf8(value.to_vec()).map_err(|_| "invalid cluster text".into())
            }
            _ => Err("unexpected cluster reply".into()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct NodeInfo {
    id: String,
    address: String,
    epoch: u64,
    owned: Vec<u16>,
}

struct ClusterMap {
    nodes: Vec<NodeInfo>,
    owners: Vec<Option<String>>,
    epoch: u64,
}

async fn create_cluster(
    addresses: &[String],
    auth: Option<&(String, String)>,
) -> Result<(), String> {
    if addresses.is_empty() {
        return Err("create requires at least one host:port".into());
    }
    let mut clients = Vec::with_capacity(addresses.len());
    let mut nodes = Vec::with_capacity(addresses.len());
    for address in addresses {
        let (host, port) = split_address(address)?;
        let mut last_error = String::new();
        let mut connected = None;
        for _ in 0..50 {
            match Client::connect(address, auth).await {
                Ok(client) => {
                    connected = Some(client);
                    break;
                }
                Err(error) => {
                    last_error = error;
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        }
        let mut client = connected.ok_or_else(|| last_error.clone())?;
        let id = match client.command(&[b"CLUSTER", b"MYID"]).await? {
            Reply::Bulk(Some(id)) => {
                String::from_utf8(id.to_vec()).map_err(|_| "invalid node id".to_string())?
            }
            _ => return Err(format!("CLUSTER MYID failed for {address}")),
        };
        nodes.push(ClusterNode { id, host, port });
        clients.push(client);
    }
    let mut slots = Vec::new();
    let base = SLOT_COUNT / nodes.len();
    let extra = SLOT_COUNT % nodes.len();
    let mut start = 0usize;
    for (index, node) in nodes.iter().enumerate() {
        let count = base + usize::from(index < extra);
        if count > 0 {
            slots.push(SlotRange {
                start: start as u16,
                end: (start + count - 1) as u16,
                node_id: node.id.clone(),
            });
            start += count;
        }
    }
    let payload = serde_json::to_vec(&ConfigPayload {
        nodes: nodes.clone(),
        slots,
    })
    .map_err(|error| error.to_string())?;
    for client in &mut clients {
        set_config(client, 1, &payload).await?;
    }
    for client in &mut clients {
        wait_cluster_ok(client).await?;
    }
    println!(
        "cluster created: nodes={} slots={SLOT_COUNT} epoch=1",
        nodes.len()
    );
    Ok(())
}

async fn reshard(
    seed: &str,
    from: &str,
    to: &str,
    count: usize,
    auth: Option<&(String, String)>,
) -> Result<(), String> {
    if count == 0 || count > SLOT_COUNT {
        return Err("slots must be between 1 and 16384".into());
    }
    let mut seed_client = Client::connect(seed, auth).await?;
    let mut map = cluster_map(&mut seed_client).await?;
    let source = map
        .nodes
        .iter()
        .find(|node| node.id == from)
        .ok_or_else(|| format!("unknown source node id {from}"))?
        .clone();
    let target = map
        .nodes
        .iter()
        .find(|node| node.id == to)
        .ok_or_else(|| format!("unknown target node id {to}"))?
        .clone();
    if from == to {
        return Err("source and target nodes must differ".into());
    }
    let moving: Vec<u16> = map
        .owners
        .iter()
        .enumerate()
        .filter_map(|(slot, owner)| (owner.as_deref() == Some(from)).then_some(slot as u16))
        .take(count)
        .collect();
    if moving.len() != count {
        return Err(format!(
            "source owns only {} slots, cannot move {count}",
            moving.len()
        ));
    }

    let mut clients = HashMap::new();
    for node in &map.nodes {
        clients.insert(node.id.clone(), Client::connect(&node.address, auth).await?);
    }
    let started = tokio::time::Instant::now();
    let mut prepare_time = Duration::ZERO;
    let mut getkeys_time = Duration::ZERO;
    let mut migrate_time = Duration::ZERO;
    let mut node_time = Duration::ZERO;
    let mut config_time = Duration::ZERO;
    let mut wait_time = Duration::ZERO;
    let mut keys_migrated = 0usize;
    let phase_started = tokio::time::Instant::now();
    set_slots(clients.get_mut(to).unwrap(), &moving, "IMPORTING", from).await?;
    prepare_time += phase_started.elapsed();
    let phase_started = tokio::time::Instant::now();
    set_slots(clients.get_mut(from).unwrap(), &moving, "MIGRATING", to).await?;
    prepare_time += phase_started.elapsed();

    let (host, port) = split_address(&target.address)?;
    let port = port.to_string();
    loop {
        let phase_started = tokio::time::Instant::now();
        let keys_by_slot = get_keys_in_slots(clients.get_mut(from).unwrap(), &moving).await?;
        getkeys_time += phase_started.elapsed();
        let mut commands = Vec::new();
        let mut round_keys = 0usize;
        for (_, keys) in keys_by_slot {
            if keys.is_empty() {
                continue;
            }
            round_keys += keys.len();
            let mut args = vec![
                Bytes::from_static(b"MIGRATE"),
                Bytes::copy_from_slice(host.as_bytes()),
                Bytes::copy_from_slice(port.as_bytes()),
                Bytes::from_static(b""),
                Bytes::from_static(b"0"),
                Bytes::from_static(b"5000"),
                Bytes::from_static(b"REPLACE"),
                Bytes::from_static(b"KEYS"),
            ];
            args.extend(keys);
            commands.push(args);
        }
        if commands.is_empty() {
            break;
        }
        let phase_started = tokio::time::Instant::now();
        let replies = clients.get_mut(from).unwrap().pipeline(&commands).await?;
        migrate_time += phase_started.elapsed();
        for reply in replies {
            match reply {
                Reply::Simple(value) if value == "OK" => {}
                Reply::Error(error) => return Err(error),
                _ => return Err("unexpected MIGRATE response".into()),
            }
        }
        keys_migrated += round_keys;
    }

    let mut node_order = vec![target.id.as_str(), source.id.as_str()];
    node_order.extend(
        map.nodes
            .iter()
            .map(|node| node.id.as_str())
            .filter(|node_id| *node_id != target.id && *node_id != source.id),
    );
    for node_id in node_order {
        let phase_started = tokio::time::Instant::now();
        set_slots(clients.get_mut(node_id).unwrap(), &moving, "NODE", to).await?;
        node_time += phase_started.elapsed();
    }
    for slot in &moving {
        map.owners[*slot as usize] = Some(to.to_string());
    }

    let nodes = map
        .nodes
        .iter()
        .map(|node| ClusterNode {
            id: node.id.clone(),
            host: split_address(&node.address)
                .map(|pair| pair.0)
                .unwrap_or_default(),
            port: split_address(&node.address)
                .map(|pair| pair.1)
                .unwrap_or_default(),
        })
        .collect::<Vec<_>>();
    let slots = owner_ranges(&map.owners);
    let payload =
        serde_json::to_vec(&ConfigPayload { nodes, slots }).map_err(|error| error.to_string())?;
    let mut epoch = map.epoch;
    for node in &map.nodes {
        let info = clients
            .get_mut(&node.id)
            .unwrap()
            .cluster_text(b"INFO")
            .await?;
        epoch = epoch.max(parse_info_epoch(&info)?);
    }
    let epoch = epoch.saturating_add(1);
    for node in &map.nodes {
        let phase_started = tokio::time::Instant::now();
        set_config(clients.get_mut(&node.id).unwrap(), epoch, &payload).await?;
        config_time += phase_started.elapsed();
    }
    for node in &map.nodes {
        let phase_started = tokio::time::Instant::now();
        wait_cluster_ok(clients.get_mut(&node.id).unwrap()).await?;
        wait_time += phase_started.elapsed();
    }
    let elapsed = started.elapsed().as_secs_f64().max(0.001);
    let keys_per_sec = keys_migrated as f64 / elapsed;
    println!(
        "reshard complete: slots={} keys={} keys_per_sec={keys_per_sec:.0} epoch={epoch}",
        moving.len(),
        keys_migrated
    );
    println!(
        "reshard_profile prepare_ms={} getkeys_ms={} migrate_ms={} node_ms={} setconfig_ms={} wait_ms={}",
        prepare_time.as_millis(),
        getkeys_time.as_millis(),
        migrate_time.as_millis(),
        node_time.as_millis(),
        config_time.as_millis(),
        wait_time.as_millis()
    );
    Ok(())
}

async fn check_cluster(seed: &str, auth: Option<&(String, String)>) -> Result<(), String> {
    let mut seed_client = Client::connect(seed, auth).await?;
    let initial = cluster_map(&mut seed_client).await?;
    let mut maps = Vec::new();
    for node in &initial.nodes {
        let mut client = Client::connect(&node.address, auth).await?;
        maps.push((node.id.clone(), cluster_map(&mut client).await?));
    }
    let Some((_, reference)) = maps.first() else {
        return Err("cluster has no nodes".into());
    };
    if reference.owners.iter().any(Option::is_none) {
        return Err("cluster has unassigned slots".into());
    }
    for (id, map) in &maps {
        if map.owners != reference.owners
            || map.epoch != reference.epoch
            || map.nodes != reference.nodes
        {
            return Err(format!("node {id} disagrees about cluster config"));
        }
    }
    println!(
        "cluster check: nodes={} slots={} epoch={} agreement=ok",
        maps.len(),
        SLOT_COUNT,
        reference.epoch
    );
    Ok(())
}

async fn cluster_map(client: &mut Client) -> Result<ClusterMap, String> {
    let text = client.cluster_text(b"NODES").await?;
    let mut nodes = parse_nodes(&text)?;
    nodes.sort_by(|left, right| left.id.cmp(&right.id));
    let mut owners = vec![None; SLOT_COUNT];
    for node in &nodes {
        for slot in &node.owned {
            let owner = &mut owners[*slot as usize];
            if owner.replace(node.id.clone()).is_some() {
                return Err(format!("slot {slot} has multiple owners"));
            }
        }
    }
    let info = client.cluster_text(b"INFO").await?;
    let epoch = parse_info_epoch(&info)?;
    Ok(ClusterMap {
        nodes,
        owners,
        epoch,
    })
}

fn parse_nodes(text: &str) -> Result<Vec<NodeInfo>, String> {
    let mut nodes = Vec::new();
    for line in text.lines().filter(|line| !line.trim().is_empty()) {
        let fields: Vec<_> = line.split_ascii_whitespace().collect();
        if fields.len() < 8 {
            return Err("invalid CLUSTER NODES line".into());
        }
        let address = fields[1]
            .split('@')
            .next()
            .ok_or("invalid node address")?
            .split(',')
            .next()
            .unwrap_or_default()
            .to_string();
        let epoch = fields[6].parse().map_err(|_| "invalid node epoch")?;
        let mut owned = Vec::new();
        for range in fields
            .iter()
            .skip(8)
            .filter(|range| !range.starts_with('['))
        {
            if let Some((start, end)) = range.split_once('-') {
                let start: usize = start.parse().map_err(|_| "invalid slot range")?;
                let end: usize = end.parse().map_err(|_| "invalid slot range")?;
                if start > end || end >= SLOT_COUNT {
                    return Err("invalid slot range".into());
                }
                owned.extend((start..=end).map(|slot| slot as u16));
            } else {
                let slot: usize = range.parse().map_err(|_| "invalid slot")?;
                if slot >= SLOT_COUNT {
                    return Err("invalid slot".into());
                }
                owned.push(slot as u16);
            }
        }
        nodes.push(NodeInfo {
            id: fields[0].to_string(),
            address,
            epoch,
            owned,
        });
    }
    Ok(nodes)
}

fn owner_ranges(owners: &[Option<String>]) -> Vec<SlotRange> {
    let mut ranges = Vec::new();
    let mut start = 0usize;
    while start < owners.len() {
        let Some(owner) = owners[start].as_ref() else {
            start += 1;
            continue;
        };
        let mut end = start;
        while end + 1 < owners.len() && owners[end + 1].as_ref() == Some(owner) {
            end += 1;
        }
        ranges.push(SlotRange {
            start: start as u16,
            end: end as u16,
            node_id: owner.clone(),
        });
        start = end + 1;
    }
    ranges
}

async fn set_config(client: &mut Client, epoch: u64, payload: &[u8]) -> Result<(), String> {
    let epoch = epoch.to_string();
    command_ok(
        client,
        &[b"CLUSTER", b"SETCONFIG", epoch.as_bytes(), payload],
    )
    .await
}

async fn command_ok(client: &mut Client, args: &[&[u8]]) -> Result<(), String> {
    match client.command(args).await? {
        Reply::Simple(value) if value == "OK" => Ok(()),
        _ => Err("unexpected command response".into()),
    }
}

async fn set_slots(
    client: &mut Client,
    slots: &[u16],
    action: &str,
    node_id: &str,
) -> Result<(), String> {
    let slot_args = slots.iter().map(u16::to_string).collect::<Vec<_>>();
    let mut args = vec![
        b"CLUSTER".as_slice(),
        b"SETSLOT",
        b"BATCH",
        action.as_bytes(),
        node_id.as_bytes(),
    ];
    args.extend(slot_args.iter().map(|slot| slot.as_bytes()));
    command_ok(client, &args).await
}

async fn get_keys_in_slots(
    client: &mut Client,
    slots: &[u16],
) -> Result<Vec<(u16, Vec<Bytes>)>, String> {
    let commands = slots
        .iter()
        .map(|slot| {
            vec![
                Bytes::from_static(b"CLUSTER"),
                Bytes::from_static(b"GETKEYSINSLOT"),
                Bytes::from(slot.to_string().into_bytes()),
                Bytes::from_static(b"100"),
            ]
        })
        .collect::<Vec<_>>();
    let replies = client.pipeline(&commands).await?;
    slots
        .iter()
        .copied()
        .zip(replies)
        .map(|(slot, reply)| {
            let Reply::Array(Some(keys)) = reply else {
                return Err("invalid GETKEYSINSLOT response".to_string());
            };
            let keys = keys
                .into_iter()
                .map(|reply| match reply {
                    Reply::Bulk(Some(key)) => Ok(key),
                    _ => Err("invalid GETKEYSINSLOT response".to_string()),
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok((slot, keys))
        })
        .collect()
}

async fn wait_cluster_ok(client: &mut Client) -> Result<(), String> {
    let start = tokio::time::Instant::now();
    loop {
        let info = client.cluster_text(b"INFO").await?;
        if info.lines().any(|line| line == "cluster_state:ok") {
            return Ok(());
        }
        if start.elapsed() > Duration::from_secs(30) {
            return Err("cluster did not reach cluster_state:ok".into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn parse_info_epoch(info: &str) -> Result<u64, String> {
    info.lines()
        .find_map(|line| line.strip_prefix("cluster_current_epoch:"))
        .ok_or_else(|| "CLUSTER INFO has no current epoch".to_string())?
        .parse()
        .map_err(|_| "invalid cluster epoch".into())
}

fn split_address(address: &str) -> Result<(String, u16), String> {
    let (host, port) = address.rsplit_once(':').ok_or("expected host:port")?;
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let port = port.parse().map_err(|_| "invalid port")?;
    if host.is_empty() || port == 0 {
        return Err("invalid host:port".into());
    }
    Ok((host.to_string(), port))
}
