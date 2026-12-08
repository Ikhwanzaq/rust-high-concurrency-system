use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use mlua::{
    Error as LuaError, Function, HookTriggers, Lua, LuaOptions, StdLib, Table, Value, Variadic,
    VmState,
};
use parking_lot::Mutex;
use sha1::{Digest, Sha1};
use tracing::debug;

use crate::resp;

const DEFAULT_MEMORY_LIMIT: usize = 64 << 20;
const SCRIPT_KILLED: &str = "Script killed by user with SCRIPT KILL";
const SCRIPT_UNKILLABLE: &str = "UNKILLABLE Sorry the script already executed write commands against the dataset. You can either wait for the script termination or kill the server in order to kill the script.";
const SCRIPT_RUNNING: u8 = 0;
const SCRIPT_KILL_REQUESTED: u8 = 1;
const SCRIPT_WROTE: u8 = 2;
const REDIS_FIELDS: [&str; 9] = [
    "error_reply",
    "status_reply",
    "sha1hex",
    "setresp",
    "log",
    "LOG_DEBUG",
    "LOG_VERBOSE",
    "LOG_NOTICE",
    "LOG_WARNING",
];

#[derive(Default)]
struct Scripts {
    generation: u64,
    sources: HashMap<String, Arc<str>>,
}

pub struct ScriptControl {
    id: u64,
    state: AtomicU8,
    started: Instant,
    time_limit: Duration,
}

impl ScriptControl {
    pub fn check_kill(&self) -> Result<(), String> {
        if self.state.load(Ordering::SeqCst) == SCRIPT_KILL_REQUESTED {
            Err(SCRIPT_KILLED.into())
        } else {
            Ok(())
        }
    }

    pub fn mark_write(&self) -> Result<(), String> {
        match self.state.compare_exchange(
            SCRIPT_RUNNING,
            SCRIPT_WROTE,
            Ordering::SeqCst,
            Ordering::SeqCst,
        ) {
            Ok(_) | Err(SCRIPT_WROTE) => Ok(()),
            Err(SCRIPT_KILL_REQUESTED) => Err(SCRIPT_KILLED.into()),
            Err(_) => unreachable!(),
        }
    }
}

pub struct EvalOptions<'a> {
    pub source: Option<&'a [u8]>,
    pub sha: Option<&'a [u8]>,
    pub keys: &'a [Bytes],
    pub args: &'a [Bytes],
    pub read_only: bool,
    pub time_limit: Duration,
    pub memory_limit: usize,
}

struct RunOptions<'a> {
    keys: &'a [Bytes],
    args: &'a [Bytes],
    read_only: bool,
    control: Arc<ScriptControl>,
    sha: &'a str,
}

struct LuaVm {
    lua: Lua,
    generation: u64,
    functions: HashMap<String, Function>,
    redis_fields: Vec<(&'static str, Value)>,
    values: Table,
    environment: Table,
    global_sha: Rc<RefCell<String>>,
    hook_control: Rc<RefCell<Option<Arc<ScriptControl>>>>,
}

struct ScriptHook<'a>(&'a RefCell<Option<Arc<ScriptControl>>>);

impl ScriptHook<'_> {
    fn enter(
        hook_control: &RefCell<Option<Arc<ScriptControl>>>,
        control: Arc<ScriptControl>,
    ) -> ScriptHook<'_> {
        *hook_control.borrow_mut() = Some(control);
        ScriptHook(hook_control)
    }
}

impl Drop for ScriptHook<'_> {
    fn drop(&mut self) {
        self.0.borrow_mut().take();
    }
}

thread_local! {
    static VM: RefCell<Option<LuaVm>> = const { RefCell::new(None) };
}

static SCRIPTS: OnceLock<Mutex<Scripts>> = OnceLock::new();
static ACTIVE: OnceLock<Mutex<BTreeMap<u64, Arc<ScriptControl>>>> = OnceLock::new();
static NEXT_ID: AtomicU64 = AtomicU64::new(1);
static PROFILE_SEQUENCE: AtomicU64 = AtomicU64::new(0);
static RUN_PROFILE_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn scripts() -> &'static Mutex<Scripts> {
    SCRIPTS.get_or_init(|| Mutex::new(Scripts::default()))
}

fn active() -> &'static Mutex<BTreeMap<u64, Arc<ScriptControl>>> {
    ACTIVE.get_or_init(|| Mutex::new(BTreeMap::new()))
}

pub(crate) fn profile_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var_os("RHCS_LUA_PROFILE").is_some())
}

pub fn script_sha(source: &[u8]) -> String {
    format!("{:x}", Sha1::digest(source))
}

pub(crate) fn script_busy_in(id: u64) -> Option<Duration> {
    active()
        .lock()
        .get(&id)
        .map(|control| control.time_limit.saturating_sub(control.started.elapsed()))
}

pub fn load(source: &[u8]) -> Result<String, String> {
    let source = std::str::from_utf8(source).map_err(|_| "ERR invalid script encoding")?;
    let sha = script_sha(source.as_bytes());
    VM.with(|cell| {
        let mut slot = cell.borrow_mut();
        let vm = vm(&mut slot)?;
        let function = vm
            .lua
            .load(source)
            .set_name("user_script")
            .into_function()
            .map_err(lua_error)?;
        let _ = function
            .set_environment(vm.environment.clone())
            .map_err(lua_error)?;
        vm.functions.insert(sha.clone(), function);
        let mut cache = scripts().lock();
        cache.sources.insert(sha.clone(), Arc::from(source));
        Ok(sha)
    })
}

pub fn exists(shas: &[Bytes]) -> Vec<bool> {
    let cache = scripts().lock();
    shas.iter()
        .map(|sha| {
            std::str::from_utf8(sha)
                .ok()
                .is_some_and(|sha| cache.sources.contains_key(sha))
        })
        .collect()
}

pub fn flush() {
    let mut cache = scripts().lock();
    cache.sources.clear();
    cache.generation = cache.generation.wrapping_add(1);
}

pub fn kill() -> Result<(), String> {
    let active = active().lock();
    let Some(script) = active.values().find(|script| {
        script.started.elapsed() >= script.time_limit
            && script.state.load(Ordering::SeqCst) != SCRIPT_WROTE
    }) else {
        if active.values().any(|script| {
            script.started.elapsed() >= script.time_limit
                && script.state.load(Ordering::SeqCst) == SCRIPT_WROTE
        }) {
            return Err(SCRIPT_UNKILLABLE.into());
        }
        return Err("NOTBUSY No scripts in execution right now.".into());
    };
    loop {
        match script.state.load(Ordering::SeqCst) {
            SCRIPT_RUNNING => {
                if script
                    .state
                    .compare_exchange(
                        SCRIPT_RUNNING,
                        SCRIPT_KILL_REQUESTED,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    )
                    .is_ok()
                {
                    return Ok(());
                }
            }
            SCRIPT_KILL_REQUESTED => return Ok(()),
            SCRIPT_WROTE => return Err(SCRIPT_UNKILLABLE.into()),
            _ => unreachable!(),
        }
    }
}

pub fn eval<F, M, G>(
    options: EvalOptions<'_>,
    mut execute: F,
    mark_shards: M,
) -> Result<resp::Reply, String>
where
    F: FnMut(&[Bytes], bool, u8, &ScriptControl) -> Result<resp::Reply, String>,
    M: FnOnce(u64) -> G,
{
    let profile_seq = profile_enabled().then(|| PROFILE_SEQUENCE.fetch_add(1, Ordering::Relaxed));
    let profile = profile_seq.filter(|seq| *seq < 16 || *seq % 10_000 == 0);
    let total_started = profile.map(|_| Instant::now());
    let source_started = profile.map(|_| Instant::now());
    let (sha, source) = if let Some(source) = options.source {
        let source = std::str::from_utf8(source).map_err(|_| "ERR invalid script encoding")?;
        let sha = script_sha(source.as_bytes());
        let mut cache = scripts().lock();
        cache.sources.insert(sha.clone(), Arc::from(source));
        (sha, Arc::<str>::from(source))
    } else {
        let sha = std::str::from_utf8(options.sha.ok_or("ERR wrong number of arguments")?)
            .map_err(|_| "NOSCRIPT No matching script. Please use EVAL.")?
            .to_ascii_lowercase();
        let source = scripts()
            .lock()
            .sources
            .get(&sha)
            .cloned()
            .ok_or("NOSCRIPT No matching script. Please use EVAL.")?;
        (sha, source)
    };
    let source_ns = source_started.map_or(0, |started| started.elapsed().as_nanos());
    if sha.is_empty() {
        return Err("NOSCRIPT No matching script. Please use EVAL.".into());
    }

    let active_started = profile.map(|_| Instant::now());
    let control = Arc::new(ScriptControl {
        id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
        state: AtomicU8::new(SCRIPT_RUNNING),
        started: Instant::now(),
        time_limit: options.time_limit,
    });
    active().lock().insert(control.id, control.clone());
    let active_insert_ns = active_started.map_or(0, |started| started.elapsed().as_nanos());
    let marker_started = profile.map(|_| Instant::now());
    let marker = mark_shards(control.id);
    let marker_ns = marker_started.map_or(0, |started| started.elapsed().as_nanos());
    let mut vm_ns = 0;
    let mut memory_limit_ns = 0;
    let mut generation_ns = 0;
    let mut function_ns = 0;
    let mut cache_hit = false;
    let mut run_ns = 0;
    let result = VM.with(|cell| {
        let mut slot = cell.borrow_mut();
        let vm_started = profile.map(|_| Instant::now());
        let vm = vm(&mut slot)?;
        vm_ns = vm_started.map_or(0, |started| started.elapsed().as_nanos());
        let memory_started = profile.map(|_| Instant::now());
        vm.lua
            .set_memory_limit(options.memory_limit.max(1))
            .map_err(lua_error)?;
        memory_limit_ns = memory_started.map_or(0, |started| started.elapsed().as_nanos());
        let generation_started = profile.map(|_| Instant::now());
        let generation = scripts().lock().generation;
        generation_ns = generation_started.map_or(0, |started| started.elapsed().as_nanos());
        if vm.generation != generation {
            vm.functions.clear();
            vm.generation = generation;
        }
        let function_started = profile.map(|_| Instant::now());
        let function = if let Some(function) = vm.functions.get(&sha) {
            cache_hit = true;
            function.clone()
        } else {
            let function = vm
                .lua
                .load(source.as_ref())
                .set_name("user_script")
                .into_function()
                .map_err(lua_error)?;
            let _ = function
                .set_environment(vm.environment.clone())
                .map_err(lua_error)?;
            vm.functions.insert(sha.clone(), function.clone());
            function
        };
        function_ns = function_started.map_or(0, |started| started.elapsed().as_nanos());
        let run_started = profile.map(|_| Instant::now());
        let result = run(
            vm,
            function,
            RunOptions {
                keys: options.keys,
                args: options.args,
                read_only: options.read_only,
                control: control.clone(),
                sha: &sha,
            },
            &mut execute,
        );
        run_ns = run_started.map_or(0, |started| started.elapsed().as_nanos());
        result
    });
    drop(marker);
    let remove_started = profile.map(|_| Instant::now());
    active().lock().remove(&control.id);
    let active_remove_ns = remove_started.map_or(0, |started| started.elapsed().as_nanos());
    if let (Some(seq), Some(started)) = (profile, total_started) {
        eprintln!(
            "lua_profile seq={seq} source_ns={source_ns} active_insert_ns={active_insert_ns} marker_ns={marker_ns} vm_ns={vm_ns} set_memory_ns={memory_limit_ns} generation_lock_ns={generation_ns} function_ns={function_ns} cache_hit={cache_hit} run_ns={run_ns} active_remove_ns={active_remove_ns} total_ns={}",
            started.elapsed().as_nanos()
        );
    }
    result
}

fn vm(slot: &mut Option<LuaVm>) -> Result<&mut LuaVm, String> {
    if slot.is_none() {
        let lua = Lua::new_with(StdLib::ALL_SAFE, LuaOptions::default()).map_err(lua_error)?;
        lua.set_memory_limit(DEFAULT_MEMORY_LIMIT)
            .map_err(lua_error)?;
        let globals = lua.globals();
        for name in [
            "dofile",
            "load",
            "loadfile",
            "loadstring",
            "os",
            "io",
            "package",
            "require",
            "debug",
            "rawset",
            "setmetatable",
            "getfenv",
            "setfenv",
            "coroutine",
        ] {
            globals.set(name, Value::Nil).map_err(lua_error)?;
        }
        let redis_base = lua
            .create_table_with_capacity(0, REDIS_FIELDS.len())
            .map_err(lua_error)?;
        install_redis(&lua, &redis_base).map_err(lua_error)?;
        let redis_fields = REDIS_FIELDS
            .into_iter()
            .map(|name| redis_base.raw_get::<Value>(name).map(|value| (name, value)))
            .collect::<mlua::Result<Vec<_>>>()
            .map_err(lua_error)?;
        let values = lua.create_table().map_err(lua_error)?;
        let values_metatable = lua.create_table().map_err(lua_error)?;
        values_metatable
            .set("__index", globals)
            .map_err(lua_error)?;
        values.set_metatable(Some(values_metatable));
        let environment = lua.create_table().map_err(lua_error)?;
        values
            .raw_set("_G", environment.clone())
            .map_err(lua_error)?;
        let global_sha = Rc::new(RefCell::new(String::new()));
        let sha_for_error = global_sha.clone();
        let readonly_write = lua
            .create_function(move |lua, (_table, _key, _value): (Table, Value, Value)| {
                let line = lua
                    .inspect_stack(1)
                    .map(|frame| frame.curr_line())
                    .filter(|line| *line > 0)
                    .unwrap_or(1);
                let global_sha = sha_for_error.borrow().clone();
                Err::<(), _>(LuaError::RuntimeError(format!(
                    "ERR user_script:{line}: Attempt to modify a readonly table script: {global_sha}, on @user_script:{line}."
                )))
            })
            .map_err(lua_error)?;
        let environment_metatable = lua.create_table().map_err(lua_error)?;
        environment_metatable
            .set("__index", values.clone())
            .map_err(lua_error)?;
        environment_metatable
            .set("__newindex", readonly_write.clone())
            .map_err(lua_error)?;
        environment_metatable
            .set("__metatable", false)
            .map_err(lua_error)?;
        environment.set_metatable(Some(environment_metatable));
        let hook_control = Rc::new(RefCell::new(None::<Arc<ScriptControl>>));
        let control_for_hook = hook_control.clone();
        lua.set_hook(
            HookTriggers {
                every_nth_instruction: Some(1000),
                ..HookTriggers::default()
            },
            move |_, _| {
                if let Some(control) = control_for_hook.borrow().as_ref() {
                    control.check_kill().map_err(LuaError::RuntimeError)?;
                }
                Ok(VmState::Continue)
            },
        );
        *slot = Some(LuaVm {
            lua,
            generation: scripts().lock().generation,
            functions: HashMap::new(),
            redis_fields,
            values,
            environment,
            global_sha,
            hook_control,
        });
    }
    Ok(slot.as_mut().expect("initialized Lua VM"))
}

fn run<F>(
    vm: &LuaVm,
    function: Function,
    options: RunOptions<'_>,
    execute: &mut F,
) -> Result<resp::Reply, String>
where
    F: FnMut(&[Bytes], bool, u8, &ScriptControl) -> Result<resp::Reply, String>,
{
    let profile_seq =
        profile_enabled().then(|| RUN_PROFILE_SEQUENCE.fetch_add(1, Ordering::Relaxed));
    let profile = profile_seq.filter(|seq| *seq < 16 || *seq % 10_000 == 0);
    let total_started = profile.map(|_| Instant::now());
    let RunOptions {
        keys,
        args,
        read_only,
        control,
        sha,
    } = options;
    let lua = &vm.lua;
    let setup_started = profile.map(|_| Instant::now());
    *vm.global_sha.borrow_mut() = sha.to_owned();
    let key_table = lua
        .create_table_with_capacity(keys.len(), 0)
        .map_err(lua_error)?;
    for (index, key) in keys.iter().enumerate() {
        key_table
            .raw_set(
                index + 1,
                lua.create_string(key.as_ref()).map_err(lua_error)?,
            )
            .map_err(lua_error)?;
    }
    let arg_table = lua
        .create_table_with_capacity(args.len(), 0)
        .map_err(lua_error)?;
    for (index, arg) in args.iter().enumerate() {
        arg_table
            .raw_set(
                index + 1,
                lua.create_string(arg.as_ref()).map_err(lua_error)?,
            )
            .map_err(lua_error)?;
    }
    let redis = lua
        .create_table_with_capacity(0, vm.redis_fields.len() + 2)
        .map_err(lua_error)?;
    for (name, value) in &vm.redis_fields {
        redis.raw_set(*name, value.clone()).map_err(lua_error)?;
    }
    let resp_version = Rc::new(Cell::new(2u8));
    let setresp_version = resp_version.clone();
    redis
        .set(
            "setresp",
            lua.create_function(move |_, version: i64| {
                if version == 2 || version == 3 {
                    setresp_version.set(version as u8);
                    Ok(())
                } else {
                    Err(LuaError::RuntimeError(
                        "RESP3 is not supported by this server".into(),
                    ))
                }
            })
            .map_err(lua_error)?,
        )
        .map_err(lua_error)?;
    vm.values.raw_set("KEYS", key_table).map_err(lua_error)?;
    vm.values.raw_set("ARGV", arg_table).map_err(lua_error)?;
    vm.values
        .raw_set("redis", redis.clone())
        .map_err(lua_error)?;
    let setup_ns = setup_started.map_or(0, |started| started.elapsed().as_nanos());
    let executor = RefCell::new(execute);
    let scope_started = profile.map(|_| Instant::now());
    let mut scope_setup_ns = 0;
    let mut lua_call_ns = 0;
    let result = lua.scope(|scope| {
        let scope_setup_started = profile.map(|_| Instant::now());
        let call_exec = &executor;
        let call_control = control.clone();
        let call_sha = sha.to_owned();
        let call_resp_version = resp_version.clone();
        let call = scope.create_function_mut(move |lua, values: Variadic<Value>| {
            let args = command_args(lua, values)?;
            call_control.check_kill().map_err(LuaError::RuntimeError)?;
            match (call_exec.borrow_mut())(&args, read_only, call_resp_version.get(), &call_control)
            {
                Ok(reply) => reply_to_lua(lua, reply, call_resp_version.get()),
                Err(error) => {
                    let line = lua
                        .inspect_stack(1)
                        .map(|frame| frame.curr_line())
                        .filter(|line| *line > 0)
                        .unwrap_or(1);
                    Err(LuaError::RuntimeError(format!(
                        "{error} script: {call_sha}, on @user_script:{line}."
                    )))
                }
            }
        })?;
        let pcall_exec = &executor;
        let pcall_control = control.clone();
        let pcall_resp_version = resp_version.clone();
        let pcall = scope.create_function_mut(move |lua, values: Variadic<Value>| {
            let args = command_args(lua, values)?;
            pcall_control.check_kill().map_err(LuaError::RuntimeError)?;
            let result = (pcall_exec.borrow_mut())(
                &args,
                read_only,
                pcall_resp_version.get(),
                &pcall_control,
            );
            match result {
                Ok(reply) => reply_to_lua(lua, reply, pcall_resp_version.get()),
                Err(error) => {
                    if error == SCRIPT_KILLED {
                        return Err(LuaError::RuntimeError(error));
                    }
                    let table = lua.create_table()?;
                    table.set("err", error)?;
                    Ok(Value::Table(table))
                }
            }
        })?;
        redis.set("call", call)?;
        redis.set("pcall", pcall)?;
        scope_setup_ns = scope_setup_started.map_or(0, |started| started.elapsed().as_nanos());
        let call_started = profile.map(|_| Instant::now());
        let _hook = ScriptHook::enter(&vm.hook_control, control.clone());
        let result = function.call::<Value>(());
        lua_call_ns = call_started.map_or(0, |started| started.elapsed().as_nanos());
        result
    });
    let scope_ns = scope_started.map_or(0, |started| started.elapsed().as_nanos());
    let convert_started = profile.map(|_| Instant::now());
    let result = result.map_err(lua_error)?;
    let reply = value_to_reply(result, resp_version.get(), 0);
    let convert_ns = convert_started.map_or(0, |started| started.elapsed().as_nanos());
    if let (Some(seq), Some(started)) = (profile, total_started) {
        eprintln!(
            "lua_run_profile seq={seq} setup_ns={setup_ns} scope_setup_ns={scope_setup_ns} lua_call_ns={lua_call_ns} scope_ns={scope_ns} convert_ns={convert_ns} total_ns={}",
            started.elapsed().as_nanos()
        );
    }
    reply
}

fn install_redis(lua: &Lua, redis: &Table) -> mlua::Result<()> {
    redis.set(
        "error_reply",
        lua.create_function(|lua, message: mlua::String| {
            let table = lua.create_table()?;
            table.set("err", message)?;
            Ok(table)
        })?,
    )?;
    redis.set(
        "status_reply",
        lua.create_function(|lua, message: mlua::String| {
            let table = lua.create_table()?;
            table.set("ok", message)?;
            Ok(table)
        })?,
    )?;
    redis.set(
        "sha1hex",
        lua.create_function(|lua, message: mlua::String| {
            lua.create_string(script_sha(message.as_bytes().as_ref()))
        })?,
    )?;
    redis.set(
        "setresp",
        lua.create_function(|_, version: i64| {
            if version == 2 || version == 3 {
                Ok(())
            } else {
                Err(LuaError::RuntimeError(
                    "RESP3 is not supported by this server".into(),
                ))
            }
        })?,
    )?;
    redis.set(
        "log",
        lua.create_function(|_, (level, message): (i64, String)| {
            debug!(level, message = %message, "redis script log");
            Ok(())
        })?,
    )?;
    for (name, level) in [
        ("LOG_DEBUG", 0),
        ("LOG_VERBOSE", 1),
        ("LOG_NOTICE", 2),
        ("LOG_WARNING", 3),
    ] {
        redis.set(name, level)?;
    }
    Ok(())
}

fn command_args(lua: &Lua, values: Variadic<Value>) -> mlua::Result<Vec<Bytes>> {
    values
        .into_iter()
        .map(|value| match value {
            Value::String(value) => Ok(Bytes::copy_from_slice(value.as_bytes().as_ref())),
            Value::Integer(value) => Ok(Bytes::from(value.to_string())),
            Value::Number(value) => Ok(Bytes::from(value.to_string())),
            Value::Boolean(false) => Ok(Bytes::new()),
            Value::Boolean(true) => Ok(Bytes::from_static(b"1")),
            Value::Nil => Ok(Bytes::new()),
            other => lua
                .coerce_string(other)
                .map_err(|error| LuaError::RuntimeError(error.to_string()))?
                .map(|value| Bytes::copy_from_slice(value.as_bytes().as_ref()))
                .ok_or_else(|| {
                    LuaError::RuntimeError(
                        "Lua redis lib command arguments must be strings or integers".into(),
                    )
                }),
        })
        .collect()
}

fn reply_to_lua(lua: &Lua, reply: resp::Reply, resp_version: u8) -> mlua::Result<Value> {
    Ok(match reply {
        resp::Reply::Simple(value) => {
            let table = lua.create_table()?;
            table.set("ok", value)?;
            Value::Table(table)
        }
        resp::Reply::Error(value) => {
            let table = lua.create_table()?;
            table.set("err", value)?;
            Value::Table(table)
        }
        resp::Reply::Int(value) => Value::Integer(value),
        resp::Reply::Bulk(Some(value)) => Value::String(lua.create_string(value.as_ref())?),
        resp::Reply::Bulk(None) | resp::Reply::Array(None) => Value::Boolean(false),
        resp::Reply::Null if resp_version == 3 => Value::Nil,
        resp::Reply::Null => Value::Boolean(false),
        resp::Reply::Boolean(value) => Value::Boolean(value),
        resp::Reply::Double(value) if resp_version == 3 => {
            let value = value
                .parse::<f64>()
                .map_err(|_| LuaError::RuntimeError("invalid RESP3 double".into()))?;
            let wrapper = lua.create_table()?;
            wrapper.set("double", value)?;
            Value::Table(wrapper)
        }
        resp::Reply::Double(value) => Value::String(lua.create_string(value)?),
        resp::Reply::Verbatim(value) => Value::String(lua.create_string(value.as_ref())?),
        resp::Reply::Map(values) if resp_version == 3 => {
            let map = lua.create_table_with_capacity(0, values.len())?;
            for (key, value) in values {
                map.raw_set(
                    reply_to_lua(lua, key, resp_version)?,
                    reply_to_lua(lua, value, resp_version)?,
                )?;
            }
            let wrapper = lua.create_table()?;
            wrapper.set("map", map)?;
            Value::Table(wrapper)
        }
        resp::Reply::Map(values) => {
            let table = lua.create_table_with_capacity(values.len() * 2, 0)?;
            for (index, (key, value)) in values.into_iter().enumerate() {
                table.raw_set(index * 2 + 1, reply_to_lua(lua, key, resp_version)?)?;
                table.raw_set(index * 2 + 2, reply_to_lua(lua, value, resp_version)?)?;
            }
            Value::Table(table)
        }
        resp::Reply::Set(values) if resp_version == 3 => {
            let set = lua.create_table_with_capacity(0, values.len())?;
            for value in values {
                set.raw_set(reply_to_lua(lua, value, resp_version)?, true)?;
            }
            let wrapper = lua.create_table()?;
            wrapper.set("set", set)?;
            Value::Table(wrapper)
        }
        resp::Reply::Set(values) | resp::Reply::Push(values) => {
            let table = lua.create_table_with_capacity(values.len(), 0)?;
            for (index, value) in values.into_iter().enumerate() {
                table.raw_set(index + 1, reply_to_lua(lua, value, resp_version)?)?;
            }
            Value::Table(table)
        }
        resp::Reply::Array(Some(values)) => {
            let table = lua.create_table()?;
            for (index, value) in values.into_iter().enumerate() {
                table.raw_set(index + 1, reply_to_lua(lua, value, resp_version)?)?;
            }
            Value::Table(table)
        }
    })
}

fn value_to_reply(value: Value, resp_version: u8, depth: usize) -> Result<resp::Reply, String> {
    if depth > 64 {
        return Err("ERR Lua table nesting is too deep".into());
    }
    match value {
        Value::Nil if resp_version == 3 => Ok(resp::Reply::Null),
        Value::Nil | Value::Boolean(false) if resp_version != 3 => Ok(resp::Reply::Bulk(None)),
        Value::Boolean(value) if resp_version == 3 => Ok(resp::Reply::Boolean(value)),
        Value::Boolean(true) => Ok(resp::Reply::Int(1)),
        Value::Integer(value) => Ok(resp::Reply::Int(value)),
        Value::Number(value) if resp_version == 3 => {
            Ok(resp::Reply::Double(crate::zset::format_score(value)))
        }
        Value::Number(value) => Ok(resp::Reply::Int(value as i64)),
        Value::String(value) => Ok(resp::Reply::Bulk(Some(Bytes::copy_from_slice(
            value.as_bytes().as_ref(),
        )))),
        Value::Table(table) => {
            if let Ok(value) = table.get::<mlua::String>("ok") {
                return Ok(resp::Reply::Simple(value.to_string_lossy()));
            }
            if let Ok(value) = table.get::<mlua::String>("err") {
                return Ok(resp::Reply::Error(value.to_string_lossy()));
            }
            if resp_version == 3 {
                let map: Value = table.raw_get("map").map_err(lua_error)?;
                if let Value::Table(map) = map {
                    let mut values = Vec::new();
                    for pair in map.pairs::<Value, Value>() {
                        let (key, value) = pair.map_err(lua_error)?;
                        values.push((
                            value_to_reply(key, resp_version, depth + 1)?,
                            value_to_reply(value, resp_version, depth + 1)?,
                        ));
                    }
                    return Ok(resp::Reply::Map(values));
                }
                let set: Value = table.raw_get("set").map_err(lua_error)?;
                if let Value::Table(set) = set {
                    let values = set
                        .pairs::<Value, Value>()
                        .map(|pair| {
                            let (value, _) = pair.map_err(lua_error)?;
                            value_to_reply(value, resp_version, depth + 1)
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    return Ok(resp::Reply::Set(values));
                }
                let double: Value = table.raw_get("double").map_err(lua_error)?;
                match double {
                    Value::Integer(value) => {
                        return Ok(resp::Reply::Double((value as f64).to_string()))
                    }
                    Value::Number(value) => {
                        return Ok(resp::Reply::Double(crate::zset::format_score(value)))
                    }
                    _ => {}
                }
            }
            let mut values = Vec::new();
            for index in 1.. {
                let value: Value = table.raw_get(index).map_err(lua_error)?;
                if value.is_nil() {
                    break;
                }
                values.push(value_to_reply(value, resp_version, depth + 1)?);
            }
            Ok(resp::Reply::Array(Some(values)))
        }
        Value::Error(error) => Err(error.to_string()),
        _ => Err("ERR Lua script attempted to return an unsupported value".into()),
    }
}

fn lua_error(error: impl std::fmt::Display) -> String {
    let error = error.to_string();
    let message = error.lines().next().unwrap_or("ERR Lua script failed");
    message
        .strip_prefix("runtime error: ")
        .unwrap_or(message)
        .to_owned()
}

pub fn parse_reply(output: BytesMut) -> Result<resp::Reply, String> {
    let mut output = output;
    let reply = resp::parse_reply(&mut output)
        .map_err(|_| "ERR invalid internal command response")?
        .ok_or("ERR empty internal command response")?;
    if !output.is_empty() {
        return Err("ERR trailing internal command response".into());
    }
    Ok(reply)
}
