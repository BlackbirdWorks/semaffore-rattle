//! The partitions of AWS, as the endpoint rules of the SDK tell them apart by the region.

/// The DNS suffix of the services of `region`; a region of no known partition is one of `aws`.
#[must_use]
pub fn dns_suffix(region: &str) -> &'static str {
    const OTHERS: [(&str, &str); 7] = [
        ("cn-", "amazonaws.com.cn"),
        ("us-iso-", "c2s.ic.gov"),
        ("us-isob-", "sc2s.sgov.gov"),
        ("us-isof-", "csp.hci.ic.gov"),
        ("eu-isoe-", "cloud.adc-e.uk"),
        ("eusc-", "amazonaws.eu"),
        ("aws-cn-", "amazonaws.com.cn"),
    ];
    OTHERS
        .iter()
        .find(|(start, _)| region.starts_with(start))
        .map_or("amazonaws.com", |(_, suffix)| suffix)
}
