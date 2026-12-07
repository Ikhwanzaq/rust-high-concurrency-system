#!/usr/bin/env python3
"""Compare core Lua scripting behavior with Redis 7.4."""

import argparse

from acl_diff import Client, require_equal


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--kvd", required=True)
    parser.add_argument("--redis", required=True)
    args = parser.parse_args()
    kvd = Client(args.kvd)
    redis = Client(args.redis)

    scripts = [
        "return 17",
        "return {redis.call('set',KEYS[1],ARGV[1]),redis.call('get',KEYS[1])}",
        "return {3.8,true,false}",
        "return {{1,2},{ok='OK'}}",
        "return {1,nil,3}",
        "return redis.pcall('get')",
        "return redis.sha1hex('hello')",
        "return redis.status_reply('OK')",
        "return redis.error_reply('ERR custom')",
        "return redis.setresp(3)",
    ]
    for index, script in enumerate(scripts):
        print(f"lua differential case {index}")
        keys = ["lua-diff:key"] if "KEYS[1]" in script else []
        command = ["EVAL", script, str(len(keys)), *keys]
        if "ARGV[1]" in script:
            command.append("value")
        require_equal(f"eval conversion {index}", kvd.call(*command), redis.call(*command))

    require_equal(
        "redis.call error format",
        kvd.call("EVAL", "return redis.call('get')", "0"),
        redis.call("EVAL", "return redis.call('get')", "0"),
    )
    source = "return redis.call('get',KEYS[1])"
    kvd_sha = kvd.call("SCRIPT", "LOAD", source)
    redis_sha = redis.call("SCRIPT", "LOAD", source)
    require_equal("script load sha", kvd_sha, redis_sha)
    require_equal(
        "script exists",
        kvd.call("SCRIPT", "EXISTS", kvd_sha),
        redis.call("SCRIPT", "EXISTS", redis_sha),
    )
    require_equal(
        "evalsha",
        kvd.call("EVALSHA", kvd_sha, "1", "lua-diff:key"),
        redis.call("EVALSHA", redis_sha, "1", "lua-diff:key"),
    )
    require_equal(
        "eval ro write rejection",
        kvd.call("EVAL_RO", "return redis.call('set',KEYS[1],'x')", "1", "lua-diff:key"),
        redis.call("EVAL_RO", "return redis.call('set',KEYS[1],'x')", "1", "lua-diff:key"),
    )
    require_equal(
        "global variable rejection",
        kvd.call("EVAL", "created_global=1", "0"),
        redis.call("EVAL", "created_global=1", "0"),
    )
    require_equal(
        "existing global write rejection",
        kvd.call("EVAL", "math=nil", "0"),
        redis.call("EVAL", "math=nil", "0"),
    )
    require_equal(
        "noscript",
        kvd.call("EVALSHA", "0" * 40, "0"),
        redis.call("EVALSHA", "0" * 40, "0"),
    )

    acl_kvd = Client(args.kvd)
    acl_redis = Client(args.redis)
    acl_user = "lua-script-user"
    acl_rules = [
        "ACL",
        "SETUSER",
        acl_user,
        "on",
        ">lua-secret",
        "-@all",
        "+@scripting",
        "+get",
        "~lua:*",
    ]
    require_equal(
        "script ACL user setup",
        acl_kvd.call(*acl_rules),
        acl_redis.call(*acl_rules),
    )
    acl_kvd_user = Client(args.kvd)
    acl_redis_user = Client(args.redis)
    require_equal(
        "script ACL auth",
        acl_kvd_user.call("AUTH", acl_user, "lua-secret"),
        acl_redis_user.call("AUTH", acl_user, "lua-secret"),
    )
    acl_eval = [
        "EVAL",
        "return redis.call('set',KEYS[1],'x')",
        "1",
        "lua-diff:acl",
    ]
    require_equal(
        "script ACL nested SET denial",
        acl_kvd_user.call(*acl_eval),
        acl_redis_user.call(*acl_eval),
    )
    del_user = ["ACL", "DELUSER", acl_user]
    require_equal(
        "script ACL cleanup",
        acl_kvd.call(*del_user),
        acl_redis.call(*del_user),
    )
    require_equal("script flush", kvd.call("SCRIPT", "FLUSH"), redis.call("SCRIPT", "FLUSH"))
    commands = (
        kvd.commands
        + redis.commands
        + acl_kvd.commands
        + acl_redis.commands
        + acl_kvd_user.commands
        + acl_redis_user.commands
    )
    print(f"Lua differential: PASS ({commands} TCP commands)")


if __name__ == "__main__":
    main()
