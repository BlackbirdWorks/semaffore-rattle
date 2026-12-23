//! What a connection written in another shape than a map is told. Each text is what semaffore answers for the same
//! document: its readers are derived, the ones here are written by hand.

use sr_config::Bootstrap;

#[test]
fn a_connection_of_another_shape_is_refused_with_the_text_of_the_original() {
    let rows = [
        ("null", "yaml: connections.c: invalid value, expected internally tagged enum Connection at line 3 column 6"),
        ("3", "yaml: connections.c: invalid value, expected internally tagged enum Connection at line 3 column 6"),
        ("[]", "yaml: connections.c: missing field `type` at line 3 column 6"),
        ("[1]", "yaml: connections.c[0]: expected a string at line 3 column 7"),
        ("[x]", "yaml: connections.c[0]: invalid value, expected one of `file`, `s3`, `valkey`, `azureBlobStorage`, `bitbucket`, `dynamodb`, `github`, `gitlab`, `googleStorage`, `http`, `kinesis`, `kubernetesConfigMap`, `mongodb`, `postgresql`, `redis`, `redshift`, `sqs` at line 3 column 7"),
        ("[null]", "yaml: connections.c[0]: empty list entry at line 3 column 7"),
        ("[[1]]", "yaml: connections.c[0]: invalid value, expected variant identifier at line 3 column 7"),
        ("!!int x", "yaml: connections.c: a variation does not fit its tag at line 1 column 1"),
        ("!!binary dGVzdA==", "yaml: connections.c: a variation has a type that is not a flag value at line 3 column 6"),
        ("{~: 1}", "yaml: connections.c: a key is not a string at line 3 column 7"),
        ("{<<: {a: 1}}", "yaml: connections.c: merge keys are not supported at line 3 column 7"),
        ("{type: []}", "yaml: connections.c.type: invalid value, expected variant identifier at line 3 column 13"),
        ("{type: {~: 1}}", "yaml: connections.c.type: invalid value, expected variant identifier at line 3 column 13"),
        ("{type: 3}", "yaml: connections.c.type: expected a string at line 3 column 13"),
        ("{type: !!binary dGVzdA==}", "yaml: connections.c.type: expected a string at line 3 column 13"),
        ("{type: !!int x}", "yaml: connections.c.type: expected a string at line 3 column 13"),
        ("{type: x}", "yaml: connections.c.type: invalid value, expected one of `file`, `s3`, `valkey`, `azureBlobStorage`, `bitbucket`, `dynamodb`, `github`, `gitlab`, `googleStorage`, `http`, `kinesis`, `kubernetesConfigMap`, `mongodb`, `postgresql`, `redis`, `redshift`, `sqs` at line 3 column 13"),
        ("{path: x}", "yaml: connections.c: missing field `type` at line 3 column 6"),
    ];
    for (connection, want) in rows {
        let text = format!("version: 2\nconnections:\n  c: {connection}\n");
        let got = Bootstrap::from_yaml(&text).map_err(|error| error.to_string());
        assert_eq!(got.err().as_deref(), Some(want), "{connection}");
    }
}
