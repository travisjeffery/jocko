use crate::principal::Principal;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// Kafka ACL resource types (matches Apache Kafka `ResourceType`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(i8)]
pub enum ResourceType {
    Unknown = 0,
    Any = 1,
    Topic = 2,
    Group = 3,
    Cluster = 4,
    TransactionalId = 5,
    DelegationToken = 6,
    User = 7,
}

impl ResourceType {
    pub fn from_i8(v: i8) -> Self {
        match v {
            1 => Self::Any,
            2 => Self::Topic,
            3 => Self::Group,
            4 => Self::Cluster,
            5 => Self::TransactionalId,
            6 => Self::DelegationToken,
            7 => Self::User,
            _ => Self::Unknown,
        }
    }
}

/// Kafka ACL resource pattern types (matches Apache Kafka `PatternType`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(i8)]
pub enum PatternType {
    Unknown = 0,
    Any = 1,
    Match = 2,
    Literal = 3,
    Prefixed = 4,
}

impl PatternType {
    pub fn from_i8(v: i8) -> Self {
        match v {
            1 => Self::Any,
            2 => Self::Match,
            3 => Self::Literal,
            4 => Self::Prefixed,
            _ => Self::Unknown,
        }
    }
}

/// Kafka ACL operations (matches Apache Kafka `AclOperation`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(i8)]
pub enum AclOperation {
    Unknown = 0,
    Any = 1,
    All = 2,
    Read = 3,
    Write = 4,
    Create = 5,
    Delete = 6,
    Alter = 7,
    Describe = 8,
    ClusterAction = 9,
    DescribeConfigs = 10,
    AlterConfigs = 11,
    IdempotentWrite = 12,
    CreateTokens = 13,
    DescribeTokens = 14,
}

impl AclOperation {
    pub fn from_i8(v: i8) -> Self {
        match v {
            1 => Self::Any,
            2 => Self::All,
            3 => Self::Read,
            4 => Self::Write,
            5 => Self::Create,
            6 => Self::Delete,
            7 => Self::Alter,
            8 => Self::Describe,
            9 => Self::ClusterAction,
            10 => Self::DescribeConfigs,
            11 => Self::AlterConfigs,
            12 => Self::IdempotentWrite,
            13 => Self::CreateTokens,
            14 => Self::DescribeTokens,
            _ => Self::Unknown,
        }
    }

    /// Kafka `AclOperation` bitmask position for `authorized_operations` fields.
    pub fn bit(self) -> i32 {
        1 << (self as i32)
    }
}

/// Kafka ACL permission types (matches Apache Kafka `AclPermissionType`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(i8)]
pub enum AclPermissionType {
    Unknown = 0,
    Any = 1,
    Deny = 2,
    Allow = 3,
}

impl AclPermissionType {
    pub fn from_i8(v: i8) -> Self {
        match v {
            1 => Self::Any,
            2 => Self::Deny,
            3 => Self::Allow,
            _ => Self::Unknown,
        }
    }
}

/// Concrete Kafka ACL binding.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AclBinding {
    pub resource_type: ResourceType,
    pub resource_name: String,
    pub pattern_type: PatternType,
    pub principal: String,
    pub host: String,
    pub operation: AclOperation,
    pub permission_type: AclPermissionType,
}

/// Filter used by `DescribeAcls` and `DeleteAcls`.
#[derive(Debug, Clone)]
pub struct AclFilter {
    pub resource_type: ResourceType,
    pub resource_name: Option<String>,
    pub pattern_type: PatternType,
    pub principal: Option<String>,
    pub host: Option<String>,
    pub operation: AclOperation,
    pub permission_type: AclPermissionType,
}

impl AclFilter {
    pub fn matches(&self, acl: &AclBinding) -> bool {
        if self.resource_type != ResourceType::Any && self.resource_type != acl.resource_type {
            return false;
        }
        if let Some(ref filter_name) = self.resource_name {
            match self.pattern_type {
                PatternType::Match => {
                    let matched = match acl.pattern_type {
                        PatternType::Literal => {
                            acl.resource_name == "*" || &acl.resource_name == filter_name
                        }
                        PatternType::Prefixed => filter_name.starts_with(&acl.resource_name),
                        _ => false,
                    };
                    if !matched {
                        return false;
                    }
                }
                PatternType::Any => {
                    if &acl.resource_name != filter_name {
                        return false;
                    }
                }
                exact => {
                    if acl.pattern_type != exact || &acl.resource_name != filter_name {
                        return false;
                    }
                }
            }
        } else if self.pattern_type != PatternType::Any
            && self.pattern_type != PatternType::Match
            && acl.pattern_type != self.pattern_type
        {
            return false;
        }

        if let Some(ref p) = self.principal
            && &acl.principal != p
        {
            return false;
        }
        if let Some(ref h) = self.host
            && &acl.host != h
        {
            return false;
        }
        if self.operation != AclOperation::Any && self.operation != acl.operation {
            return false;
        }
        if self.permission_type != AclPermissionType::Any
            && self.permission_type != acl.permission_type
        {
            return false;
        }
        true
    }
}

/// Authorizer configuration mirroring Apache Kafka's `StandardAuthorizer`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AuthorizerConfig {
    /// Enable ACL enforcement. When false, all requests are authorized.
    #[serde(default)]
    pub enabled: bool,
    /// Super users (`"User:admin"`, etc.) who bypass all ACL checks.
    #[serde(default)]
    pub super_users: HashSet<String>,
    /// Matches Kafka's `allow.everyone.if.no.acl.found` (default `true` when disabled, `false` when enforcing).
    #[serde(default)]
    pub allow_everyone_if_no_acl_found: bool,
}

/// Apache Kafka StandardAuthorizer-compatible ACL evaluator.
#[derive(Debug, Clone, Default)]
pub struct Authorizer {
    config: AuthorizerConfig,
}

impl Authorizer {
    pub fn new(config: AuthorizerConfig) -> Self {
        Self { config }
    }

    pub fn is_enabled(&self) -> bool {
        self.config.enabled
    }

    /// Evaluate whether `principal` from `host` is allowed to perform `operation` on
    /// `(resource_type, resource_name)` given the current replicated `acls`.
    pub fn authorize(
        &self,
        acls: &[AclBinding],
        principal: &Principal,
        host: &str,
        resource_type: ResourceType,
        resource_name: &str,
        operation: AclOperation,
    ) -> bool {
        if !self.config.enabled {
            return true;
        }
        let principal_str = principal.as_kafka_string();
        if self.config.super_users.contains(&principal_str)
            || self.config.super_users.contains(&principal.name)
        {
            return true;
        }

        // Collect all ACLs matching this resource (exact literal, wildcard `*`, or prefix).
        let resource_acls: Vec<&AclBinding> = acls
            .iter()
            .filter(|acl| {
                acl.resource_type == resource_type
                    && match acl.pattern_type {
                        PatternType::Literal => {
                            acl.resource_name == "*" || acl.resource_name == resource_name
                        }
                        PatternType::Prefixed => resource_name.starts_with(&acl.resource_name),
                        _ => false,
                    }
            })
            .collect();

        if resource_acls.is_empty() {
            return self.config.allow_everyone_if_no_acl_found;
        }

        let matches_principal_and_host = |acl: &AclBinding| {
            let p_ok =
                acl.principal == "User:*" || acl.principal == "*" || acl.principal == principal_str;
            let h_ok = acl.host == "*" || acl.host == host;
            p_ok && h_ok
        };

        // 1. Explicit DENY always wins (only for exact op or All).
        for acl in &resource_acls {
            if acl.permission_type == AclPermissionType::Deny
                && matches_principal_and_host(acl)
                && (acl.operation == AclOperation::All || acl.operation == operation)
            {
                return false;
            }
        }

        // 2. Explicit ALLOW (including Apache Kafka's implied Describe / DescribeConfigs ops).
        for acl in &resource_acls {
            if acl.permission_type == AclPermissionType::Allow
                && matches_principal_and_host(acl)
                && operation_implied_by(operation, acl.operation)
            {
                return true;
            }
        }

        false
    }
}

fn operation_implied_by(requested: AclOperation, granted: AclOperation) -> bool {
    if granted == AclOperation::All || granted == requested {
        return true;
    }
    match requested {
        AclOperation::Describe => matches!(
            granted,
            AclOperation::Read | AclOperation::Write | AclOperation::Delete | AclOperation::Alter
        ),
        AclOperation::DescribeConfigs => granted == AclOperation::AlterConfigs,
        _ => false,
    }
}
