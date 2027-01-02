use sha2::{Digest, Sha256};

use crate::{
    error::AppError,
    formats::{catalog, FormatDefinition},
};

/// Names and IDs can change when a pattern is copied into a rule.
pub(super) fn identify(definition: &FormatDefinition) -> Result<Option<&'static str>, AppError> {
    let digest =
        std::cell::LazyCell::new(|| format!("{:x}", Sha256::digest(definition.pattern.as_bytes())));
    for current in catalog::definitions()? {
        if definition.validation != current.validation
            || definition.value_group != current.value_group
        {
            continue;
        }
        if definition.pattern == current.pattern {
            return Ok(Some(&current.id));
        }
        let obsolete = previous_patterns(&current.id);
        if !obsolete.is_empty() && obsolete.contains(&digest.as_str()) {
            return Err(AppError::InvalidInput(format!(
                "Pattern '{}' uses an obsolete built-in definition. Recreate this rule or extraction using the current '{}' pattern.",
                definition.name, current.name
            )));
        }
    }
    Ok(None)
}

fn previous_patterns(id: &str) -> &'static [&'static str] {
    match id {
        "email" => &["ede201b91558f403b3cc812dbff24a3efcaf619071f230745bb615a01f5dfba8"],
        "ipv4" => &["272ad8c0d683d4e1c0b587315abcf7422ead345e05539b3b2eea9c9577a742ea"],
        "ipv6" => &[
            "fb7809976795097295e00f286c5f885947f647626e2a4e0b35618a005ede575d",
            "44b099f258689f7b2fdc63b6d5d607f5de6ff3e9606e2fe7b75c55c0522fa8ec",
        ],
        "mac" => &["1789c5ce499f5197dcf0fd5a6b57b5532c629f695e341940b531c5aa8d17002c"],
        "powershell-encoded" => {
            &["e941f70e0f58e3f1c3d5b090dd6b4dee4755e638a28f38317cb5619f5fcdfa23"]
        }
        "url" => &[
            "732b3ee502fe9142de9caf7dfa05b89b196d4e48701f5def2171cdb532ea3634",
            "503a5128379827604a31b39a80a90d2e5025cb6cd0ab37d44bb23b7b627e7d6b",
            "e31c684a6b1a2d0543880e82493b5b9e94851f1dbf4166658634af1715744471",
            "47378d6275edbc7f84f08d6b95d7023b463a2175c3eacd9685ab98b152854f74",
        ],
        "windows-path" => &["0a1442791c5d3642f65ec15bc5af4aeed4aeb9131e3d55226b96a7b66b6b15bb"],
        "unc-path" => &["7e5c0272e077069618bfba0c476cfb4e30a2d7f9bec67fa582ca78fac23a2754"],
        "posix-path" => &["9a018900059b194cfd54819eede75d5d3a0b66cdd0c748fb9013c8cd0a72958c"],
        _ => &[],
    }
}
