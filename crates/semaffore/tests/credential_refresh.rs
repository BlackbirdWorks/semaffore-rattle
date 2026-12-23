//! A credential refresh that fails is told in the relay's log, and the cached keys stay in use.

#![allow(clippy::unwrap_used)]

mod common;

use std::sync::Arc;

use common::{run, wiring, Collector};
use semaffore::wire::from_bootstrap;
use sr_config::Bootstrap;
use sr_log::{Capture, Format, Level, Logger};

const LINE: &str = "credential refresh failed, the cached credentials stay in use";
/// Already over, so the next use asks the endpoint again. The values are no keys.
const KEYS: &str =
    r#"{"AccessKeyId":"a","SecretAccessKey":"b","Token":"c","Expiration":"2000-01-01T00:00:00Z"}"#;

struct PodIdentity(String);

impl sr_awscreds::Environment for PodIdentity {
    fn var(&self, name: &str) -> Option<String> {
        (name == "AWS_CONTAINER_CREDENTIALS_FULL_URI").then(|| self.0.clone())
    }
}

#[test]
fn a_failed_credential_refresh_is_written_to_the_relay_log() {
    let endpoint = Collector::failing_after(1, KEYS);
    let store = Collector::start("<ListBucketResult></ListBucketResult>");
    let yaml = format!(
        "version: 2\nconnections:\n  s: {{type: s3, bucket: b, region: us-east-1, endpoint: \"{}\", pathStyle: true}}\nflags: {{sources: [{{connection: s, key: a.yaml}}]}}\n",
        store.url()
    );
    run(|handle| async move {
        let lines = Capture::default();
        let mut wiring = wiring(&handle);
        wiring.log = Logger::new(Format::Json, Level::Info, Arc::new(lines.clone()));
        wiring.aws = Arc::new(PodIdentity(endpoint.url()));
        let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
        let parts = from_bootstrap(&wiring, &bootstrap, &|_| None, None)
            .await
            .unwrap();
        let source = parts.sources.get("s").unwrap();
        source.list("").await.unwrap();
        assert_eq!(lines.lines_with(LINE), 0, "{}", lines.text());
        source.list("").await.unwrap();
        assert_eq!(lines.lines_with(LINE), 1, "{}", lines.text());
    });
}
