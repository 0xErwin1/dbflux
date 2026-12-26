//! Governance ratings of Redis commands, with the driver's language service and
//! with the core fallback used by callers that have no connection.

use dbflux_core::{
    ExecutionClassification, LanguageService, QueryLanguage, classify_query_for_governance,
};
use dbflux_driver_redis::RedisLanguageService;

fn assert_rated(queries: &[&str], expected: ExecutionClassification) {
    let services: [Option<&dyn LanguageService>; 2] = [Some(&RedisLanguageService), None];

    for query in queries {
        for service in services {
            assert_eq!(
                classify_query_for_governance(&QueryLanguage::RedisCommands, query, service),
                expected,
                "{query:?} (with service: {})",
                service.is_some()
            );
        }
    }
}

#[test]
fn quotes_and_escapes_do_not_hide_a_flush() {
    assert_rated(
        &[
            "\"flushall\"",
            "'FLUSHDB'",
            "flush\\all",
            "fl\"ush\"all",
            "FLUSHALL;",
        ],
        ExecutionClassification::Destructive,
    );
}

#[test]
fn comment_lines_do_not_hide_a_flush() {
    assert_rated(
        &["# x\nFLUSHALL", "  # a\n# b\nflushdb async"],
        ExecutionClassification::Destructive,
    );
}

#[test]
fn scripting_commands_are_admin() {
    assert_rated(
        &[
            "EVAL \"return redis.call('flushall')\" 0",
            "evalsha abc 0",
            "EVAL_RO \"return 1\" 0",
            "EVALSHA_RO abc 0",
            "FCALL f 0",
            "FCALL_RO f 0",
            "FUNCTION LOAD code",
            "# x\n\"eval\" \"return 1\" 0",
        ],
        ExecutionClassification::Admin,
    );
}

#[test]
fn server_administration_commands_are_admin() {
    assert_rated(
        &[
            "SHUTDOWN",
            "shutdown;",
            "REPLICAOF host 6379",
            "SLAVEOF NO ONE",
            "DEBUG SEGFAULT",
            "MIGRATE host 6379 key 0 100",
            "FAILOVER",
            "CLUSTER RESET",
            "CLIENT KILL ID 1",
            "SWAPDB 0 1",
            "SLOWLOG RESET",
            "LATENCY RESET",
            "MONITOR",
            "SAVE",
            "BGSAVE",
            "BGREWRITEAOF",
            "REPLCONF listening-port 1",
            "PSYNC ? -1",
            "SYNC",
        ],
        ExecutionClassification::Admin,
    );
}

#[test]
fn unparseable_input_is_not_rated_below_write() {
    assert_rated(
        &["get \"key", "info 'x", "ttl key\\"],
        ExecutionClassification::Write,
    );
    assert_rated(&["flushall \"x"], ExecutionClassification::Destructive);
}

#[test]
fn ordinary_ratings_are_unchanged() {
    assert_rated(
        &[
            "SET k v",
            "LPOP l",
            "EXPIRE k 10",
            "HSET h f v",
            "JSON.SET k $ 1",
            "FT.SEARCH idx q",
        ],
        ExecutionClassification::Write,
    );
    assert_rated(
        &["GET k", "MGET a b", "HGET h f", "KEYS *", "INFO"],
        ExecutionClassification::Read,
    );
    assert_rated(&["", "COMMAND", "HELP"], ExecutionClassification::Metadata);
    assert_rated(
        &["CONFIG SET a b", "ACL LIST"],
        ExecutionClassification::Admin,
    );
    assert_rated(
        &["FLUSHALL", "DEL k", "DEL a b"],
        ExecutionClassification::Destructive,
    );
}
