use serde::{Deserialize, Serialize};

/// A portable snapshot. Saved investigations retain the definition they applied.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FormatDefinition {
    pub id: String,
    pub name: String,
    pub pattern: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub value_group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub validation: Option<FormatValidation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub examples: Option<Vec<FormatExample>>,
}

crate::wire_enum::define! {
    /// Local checks for a captured value. They never change its spelling.
    FormatValidation {
        Ipv4Like => "ipv4-like",
        Ipv6Like => "ipv6-like",
        DomainLike => "domain-like",
        HttpUrlLike => "http-url-like",
        Ipv6 => "ipv6",
        Ipv4Cidr => "ipv4-cidr",
        Ipv6Cidr => "ipv6-cidr",
        IpPort => "ip-port",
        HttpUrl => "http-url",
        Domain => "domain",
        Email => "email",
        Mac => "mac",
        WindowsSid => "windows-sid",
        Uuid => "uuid",
        Cve => "cve",
        DefangedIpv4 => "defanged-ipv4",
        DefangedUrl => "defanged-url",
        DefangedDomain => "defanged-domain",
        PowershellEncoded => "powershell-encoded",
        Jwt => "jwt",
        Pem => "pem",
        SshPublicKey => "ssh-public-key",
        BitlockerRecoveryKey => "bitlocker-recovery-key",
        Base64 => "base64",
        Hex => "hex",
    }
}

/// Exact raw values expected from one source cell, including adjacent matches.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
#[serde(deny_unknown_fields)]
pub struct FormatExample {
    pub text: String,
    pub values: Vec<String>,
}
