//! The `SEMAPHORE_*` values over the bootstrap file: the rows of the original relay's process tests, and
//! `applyOverrides` on the listeners.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing, clippy::arithmetic_side_effects)]

use sr_config::{Bootstrap, Given, LogFormat, LogLevel, Overrides, Role};

const BASE: &str = "version: 2\nconnections:\n  fs: {type: file, path: data}\nflags:\n  sources: [{connection: fs, key: a.yaml}]\n";

fn given(variable: &str, value: &str) -> Option<Given> {
    Some(Given::new(
        value,
        format!("environment variable {variable}"),
    ))
}

fn listeners(boot: &Bootstrap) -> Vec<(String, Option<String>, Option<Role>)> {
    boot.server
        .listeners
        .iter()
        .map(|l| (l.name.clone(), l.address.clone(), l.role))
        .collect()
}

fn entry(name: &str, address: &str, role: Role) -> (String, Option<String>, Option<Role>) {
    (name.to_owned(), Some(address.to_owned()), Some(role))
}

#[test]
fn the_listen_values_move_or_add_a_listener() {
    struct Case {
        name: &'static str,
        server: &'static str,
        api: Option<&'static str>,
        ops: Option<&'static str>,
        want: Vec<(String, Option<String>, Option<Role>)>,
    }
    let cases = [
        Case {
            name: "the api listener of the file is moved",
            server: "server: {listeners: [{name: main, address: ':1', role: api}]}\n",
            api: Some("127.0.0.1:9000"),
            ops: None,
            want: vec![entry("main", "127.0.0.1:9000", Role::Api)],
        },
        Case {
            name: "ops alone keeps the default api listener",
            server: "",
            api: None,
            ops: Some(":9001"),
            want: vec![
                entry("api", ":1031", Role::Api),
                entry("ops", ":9001", Role::Ops),
            ],
        },
        Case {
            name: "a taken name gets a number",
            server: "server: {listeners: [{name: ops, address: ':1', role: api}]}\n",
            api: None,
            ops: Some(":9001"),
            want: vec![
                entry("ops", ":1", Role::Api),
                entry("ops-2", ":9001", Role::Ops),
            ],
        },
        Case {
            name: "a new api listener past a taken name",
            server: "server: {listeners: [{name: api, address: ':1', role: ops}]}\n",
            api: Some(":9000"),
            ops: None,
            want: vec![
                entry("api", ":1", Role::Ops),
                entry("api-2", ":9000", Role::Api),
            ],
        },
    ];
    for case in cases {
        let overrides = Overrides {
            listen: case.api.and_then(|v| given("SEMAPHORE_LISTEN", v)),
            ops_listen: case.ops.and_then(|v| given("SEMAPHORE_OPS_LISTEN", v)),
            ..Overrides::default()
        };
        let text = format!("{BASE}{}", case.server);
        let boot = Bootstrap::from_yaml_with(&text, &overrides).unwrap();
        assert_eq!(listeners(&boot), case.want, "{}", case.name);
    }
}

#[test]
fn a_value_is_read_as_the_file_would_say_it() {
    struct Case {
        name: &'static str,
        overrides: Overrides,
        file: &'static str,
    }
    let level = |value: &str| Overrides {
        log_level: given("SEMAPHORE_LOG_LEVEL", value),
        ..Overrides::default()
    };
    let format = |value: &str| Overrides {
        log_format: given("SEMAPHORE_LOG_FORMAT", value),
        ..Overrides::default()
    };
    let cases = [
        Case {
            name: "level debug",
            overrides: level("debug"),
            file: "observability: {logging: {level: debug}}\n",
        },
        Case {
            name: "level info",
            overrides: level("info"),
            file: "observability: {logging: {level: info}}\n",
        },
        Case {
            name: "level warn",
            overrides: level("warn"),
            file: "observability: {logging: {level: warn}}\n",
        },
        Case {
            name: "level error",
            overrides: level("error"),
            file: "observability: {logging: {level: error}}\n",
        },
        Case {
            name: "format json",
            overrides: format("json"),
            file: "observability: {logging: {format: json}}\n",
        },
        Case {
            name: "format text",
            overrides: format("text"),
            file: "observability: {logging: {format: text}}\n",
        },
        Case {
            name: "the shutdown times",
            overrides: Overrides {
                drain_delay: given("SEMAPHORE_SHUTDOWN_DRAIN_DELAY", "0s"),
                timeout: given("SEMAPHORE_SHUTDOWN_TIMEOUT", "4s"),
                ..Overrides::default()
            },
            file: "server: {shutdown: {drainDelay: 0s, timeout: 4s}}\n",
        },
        Case {
            name: "the cache directory",
            overrides: Overrides {
                cache_dir: given("SEMAPHORE_CACHE_DIR", "/var/c"),
                ..Overrides::default()
            },
            file: "cacheDir: /var/c\n",
        },
    ];
    for case in cases {
        let got = Bootstrap::from_yaml_with(BASE, &case.overrides).unwrap();
        let want = Bootstrap::from_yaml(&format!("{BASE}{}", case.file)).unwrap();
        assert_eq!(got.server.shutdown, want.server.shutdown, "{}", case.name);
        assert_eq!(
            got.observability.logging, want.observability.logging,
            "{}",
            case.name
        );
        assert_eq!(got.cache_dir, want.cache_dir, "{}", case.name);
    }
}

#[test]
fn an_empty_cache_dir_turns_the_one_of_the_file_off() {
    let overrides = Overrides {
        cache_dir: given("SEMAPHORE_CACHE_DIR", ""),
        ..Overrides::default()
    };
    let text = format!("{BASE}cacheDir: /var/c\n");
    let boot = Bootstrap::from_yaml_with(&text, &overrides).unwrap();
    assert_eq!(boot.cache_dir, None);
}

#[test]
fn a_value_of_the_file_is_kept_without_an_override() {
    let text = format!("{BASE}observability: {{logging: {{level: warn, format: text}}}}\n");
    let boot = Bootstrap::from_yaml_with(&text, &Overrides::default()).unwrap();
    let logging = boot.observability.logging.unwrap();
    assert_eq!(logging.level, Some(LogLevel::Warn));
    assert_eq!(logging.format, Some(LogFormat::Text));
}

#[test]
fn a_bad_value_is_refused_with_its_source_and_never_given_back() {
    struct Case {
        name: &'static str,
        variable: &'static str,
        value: &'static str,
        want: &'static str,
    }
    let cases = [
        Case {
            name: "listen",
            variable: "SEMAPHORE_LISTEN",
            value: "nonsense",
            want: "server.listeners[0].address: invalid value: set by environment variable SEMAPHORE_LISTEN: expected host:port such as :1031",
        },
        Case {
            name: "ops listen",
            variable: "SEMAPHORE_OPS_LISTEN",
            value: "nonsense",
            want: "server.listeners[1].address: invalid value: set by environment variable SEMAPHORE_OPS_LISTEN: expected host:port such as :1031",
        },
        Case {
            name: "log level",
            variable: "SEMAPHORE_LOG_LEVEL",
            value: "bogus",
            want: "observability.logging.level: invalid value: set by environment variable SEMAPHORE_LOG_LEVEL: allowed values: debug, info, warn or error",
        },
        Case {
            name: "log format",
            variable: "SEMAPHORE_LOG_FORMAT",
            value: "bogus",
            want: "observability.logging.format: invalid value: set by environment variable SEMAPHORE_LOG_FORMAT: allowed values: json or text",
        },
        Case {
            name: "shutdown timeout",
            variable: "SEMAPHORE_SHUTDOWN_TIMEOUT",
            value: "nonsense",
            want: "server.shutdown.timeout: invalid duration: set by environment variable SEMAPHORE_SHUTDOWN_TIMEOUT: expected a positive duration such as \"30s\"",
        },
        Case {
            name: "shutdown timeout of zero",
            variable: "SEMAPHORE_SHUTDOWN_TIMEOUT",
            value: "0ms",
            want: "server.shutdown.timeout: invalid duration: set by environment variable SEMAPHORE_SHUTDOWN_TIMEOUT: expected a positive duration such as \"30s\"",
        },
        Case {
            name: "drain delay",
            variable: "SEMAPHORE_SHUTDOWN_DRAIN_DELAY",
            value: "-1s",
            want: "server.shutdown.drainDelay: invalid duration: set by environment variable SEMAPHORE_SHUTDOWN_DRAIN_DELAY: expected a duration such as \"10s\" (\"0s\" for none)",
        },
    ];
    for case in cases {
        let value = given(case.variable, case.value);
        let mut overrides = Overrides::default();
        match case.variable {
            "SEMAPHORE_LISTEN" => overrides.listen = value,
            "SEMAPHORE_OPS_LISTEN" => overrides.ops_listen = value,
            "SEMAPHORE_LOG_LEVEL" => overrides.log_level = value,
            "SEMAPHORE_LOG_FORMAT" => overrides.log_format = value,
            "SEMAPHORE_SHUTDOWN_TIMEOUT" => overrides.timeout = value,
            _ => overrides.drain_delay = value,
        }
        let error = Bootstrap::from_yaml_with(BASE, &overrides)
            .unwrap_err()
            .to_string();
        assert_eq!(error, case.want, "{}", case.name);
        assert!(!error.contains(case.value), "{}: {error}", case.name);
    }
}
