use crate::broker::{BrokerState, acl_record_to_binding};
use crate::handlers::RequestContext;
use jocko_raft::{AclRecord, MetadataCommand, ScramCredentialRecord};
use jocko_security::{
    AclFilter, AclOperation, AclPermissionType, PatternType, ResourceType, SaslMechanism,
    derive_scram_from_salted_password,
};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::alter_user_scram_credentials_response::AlterUserScramCredentialsResult;
use kafka_protocol::messages::create_acls_response::AclCreationResult;
use kafka_protocol::messages::delete_acls_response::{
    DeleteAclsFilterResult, DeleteAclsMatchingAcl,
};
use kafka_protocol::messages::describe_acls_response::{AclDescription, DescribeAclsResource};
use kafka_protocol::messages::describe_user_scram_credentials_response::{
    CredentialInfo, DescribeUserScramCredentialsResult,
};
use kafka_protocol::messages::{
    AlterUserScramCredentialsRequest, AlterUserScramCredentialsResponse, CreateAclsRequest,
    CreateAclsResponse, DeleteAclsRequest, DeleteAclsResponse, DescribeAclsRequest,
    DescribeAclsResponse, DescribeUserScramCredentialsRequest,
    DescribeUserScramCredentialsResponse,
};
use kafka_protocol::protocol::StrBytes;
use std::collections::BTreeMap;
use std::sync::Arc;

pub async fn handle_create_acls(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: CreateAclsRequest,
) -> CreateAclsResponse {
    if !broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::Cluster,
        "kafka-cluster",
        AclOperation::Alter,
    ) {
        let results = req
            .creations
            .iter()
            .map(|_| {
                AclCreationResult::default()
                    .with_error_code(ResponseError::ClusterAuthorizationFailed.code())
            })
            .collect();
        return CreateAclsResponse::default()
            .with_throttle_time_ms(0)
            .with_results(results);
    }

    let mut to_create = Vec::new();
    let mut results = Vec::with_capacity(req.creations.len());
    for c in req.creations {
        let pattern = if c.resource_pattern_type == 0 {
            PatternType::Literal as i8
        } else {
            c.resource_pattern_type
        };
        if c.resource_name.is_empty() || c.principal.is_empty() || c.host.is_empty() {
            results.push(
                AclCreationResult::default()
                    .with_error_code(ResponseError::InvalidRequest.code())
                    .with_error_message(Some(StrBytes::from_static_str(
                        "resource_name, principal, and host must be non-empty",
                    ))),
            );
            continue;
        }
        to_create.push(AclRecord {
            resource_type: c.resource_type,
            resource_name: c.resource_name.as_str().to_string(),
            pattern_type: pattern,
            principal: c.principal.as_str().to_string(),
            host: c.host.as_str().to_string(),
            operation: c.operation,
            permission_type: c.permission_type,
        });
        results.push(AclCreationResult::default().with_error_code(0));
    }

    if !to_create.is_empty()
        && let Err(e) = broker
            .raft
            .apply(MetadataCommand::CreateAcls(to_create))
            .await
    {
        for r in &mut results {
            if r.error_code == 0 {
                r.error_code = ResponseError::UnknownServerError.code();
                r.error_message = Some(StrBytes::from_string(e.to_string()));
            }
        }
    }

    CreateAclsResponse::default()
        .with_throttle_time_ms(0)
        .with_results(results)
}

pub fn handle_describe_acls(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: DescribeAclsRequest,
) -> DescribeAclsResponse {
    if !broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::Cluster,
        "kafka-cluster",
        AclOperation::Describe,
    ) {
        return DescribeAclsResponse::default()
            .with_error_code(ResponseError::ClusterAuthorizationFailed.code());
    }

    let filter = AclFilter {
        resource_type: ResourceType::from_i8(req.resource_type_filter),
        resource_name: req
            .resource_name_filter
            .filter(|s| !s.is_empty())
            .map(|s| s.as_str().to_string()),
        pattern_type: PatternType::from_i8(if req.pattern_type_filter == 0 {
            PatternType::Any as i8
        } else {
            req.pattern_type_filter
        }),
        principal: req
            .principal_filter
            .filter(|s| !s.is_empty())
            .map(|s| s.as_str().to_string()),
        host: req
            .host_filter
            .filter(|s| !s.is_empty())
            .map(|s| s.as_str().to_string()),
        operation: AclOperation::from_i8(req.operation),
        permission_type: AclPermissionType::from_i8(req.permission_type),
    };

    let meta = broker.metadata_snapshot();
    let mut grouped: BTreeMap<(i8, String, i8), Vec<AclDescription>> = BTreeMap::new();
    for rec in &meta.acls {
        let binding = acl_record_to_binding(rec);
        if filter.matches(&binding) {
            grouped
                .entry((
                    rec.resource_type,
                    rec.resource_name.clone(),
                    rec.pattern_type,
                ))
                .or_default()
                .push(
                    AclDescription::default()
                        .with_principal(StrBytes::from_string(rec.principal.clone()))
                        .with_host(StrBytes::from_string(rec.host.clone()))
                        .with_operation(rec.operation)
                        .with_permission_type(rec.permission_type),
                );
        }
    }

    let resources = grouped
        .into_iter()
        .map(|((rt, rn, pt), acls)| {
            DescribeAclsResource::default()
                .with_resource_type(rt)
                .with_resource_name(StrBytes::from_string(rn))
                .with_pattern_type(pt)
                .with_acls(acls)
        })
        .collect();

    DescribeAclsResponse::default()
        .with_throttle_time_ms(0)
        .with_error_code(0)
        .with_resources(resources)
}

pub async fn handle_delete_acls(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: DeleteAclsRequest,
) -> DeleteAclsResponse {
    if !broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::Cluster,
        "kafka-cluster",
        AclOperation::Alter,
    ) {
        let results = req
            .filters
            .iter()
            .map(|_| {
                DeleteAclsFilterResult::default()
                    .with_error_code(ResponseError::ClusterAuthorizationFailed.code())
            })
            .collect();
        return DeleteAclsResponse::default()
            .with_throttle_time_ms(0)
            .with_filter_results(results);
    }

    let meta = broker.metadata_snapshot();
    let mut all_to_delete = Vec::new();
    let mut filter_results = Vec::with_capacity(req.filters.len());

    for f in req.filters {
        let filter = AclFilter {
            resource_type: ResourceType::from_i8(f.resource_type_filter),
            resource_name: f
                .resource_name_filter
                .filter(|s| !s.is_empty())
                .map(|s| s.as_str().to_string()),
            pattern_type: PatternType::from_i8(if f.pattern_type_filter == 0 {
                PatternType::Any as i8
            } else {
                f.pattern_type_filter
            }),
            principal: f
                .principal_filter
                .filter(|s| !s.is_empty())
                .map(|s| s.as_str().to_string()),
            host: f
                .host_filter
                .filter(|s| !s.is_empty())
                .map(|s| s.as_str().to_string()),
            operation: AclOperation::from_i8(f.operation),
            permission_type: AclPermissionType::from_i8(f.permission_type),
        };

        let mut matched = Vec::new();
        for rec in &meta.acls {
            let binding = acl_record_to_binding(rec);
            if filter.matches(&binding) {
                all_to_delete.push(rec.clone());
                matched.push(
                    DeleteAclsMatchingAcl::default()
                        .with_error_code(0)
                        .with_resource_type(rec.resource_type)
                        .with_resource_name(StrBytes::from_string(rec.resource_name.clone()))
                        .with_pattern_type(rec.pattern_type)
                        .with_principal(StrBytes::from_string(rec.principal.clone()))
                        .with_host(StrBytes::from_string(rec.host.clone()))
                        .with_operation(rec.operation)
                        .with_permission_type(rec.permission_type),
                );
            }
        }
        filter_results.push(
            DeleteAclsFilterResult::default()
                .with_error_code(0)
                .with_matching_acls(matched),
        );
    }

    if !all_to_delete.is_empty() {
        let _ = broker
            .raft
            .apply(MetadataCommand::DeleteAcls(all_to_delete))
            .await;
    }

    DeleteAclsResponse::default()
        .with_throttle_time_ms(0)
        .with_filter_results(filter_results)
}

pub fn handle_describe_user_scram_credentials(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: DescribeUserScramCredentialsRequest,
) -> DescribeUserScramCredentialsResponse {
    if !broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::Cluster,
        "kafka-cluster",
        AclOperation::Describe,
    ) {
        return DescribeUserScramCredentialsResponse::default()
            .with_error_code(ResponseError::ClusterAuthorizationFailed.code());
    }

    let meta = broker.metadata_snapshot();
    let mut by_user: BTreeMap<String, Vec<CredentialInfo>> = BTreeMap::new();
    for (user, by_mech) in &meta.scram_credentials {
        let infos = by_user.entry(user.clone()).or_default();
        for rec in by_mech.values() {
            infos.push(
                CredentialInfo::default()
                    .with_mechanism(rec.mechanism)
                    .with_iterations(rec.iterations),
            );
        }
    }

    let results = match req.users {
        Some(users) if !users.is_empty() => users
            .into_iter()
            .map(|u| {
                let name = u.name.as_str().to_string();
                match by_user.remove(&name) {
                    Some(infos) => DescribeUserScramCredentialsResult::default()
                        .with_user(u.name)
                        .with_error_code(0)
                        .with_credential_infos(infos),
                    None => DescribeUserScramCredentialsResult::default()
                        .with_user(u.name)
                        .with_error_code(ResponseError::ResourceNotFound.code()),
                }
            })
            .collect(),
        _ => by_user
            .into_iter()
            .map(|(user, infos)| {
                DescribeUserScramCredentialsResult::default()
                    .with_user(StrBytes::from_string(user))
                    .with_error_code(0)
                    .with_credential_infos(infos)
            })
            .collect(),
    };

    DescribeUserScramCredentialsResponse::default()
        .with_throttle_time_ms(0)
        .with_error_code(0)
        .with_results(results)
}

pub async fn handle_alter_user_scram_credentials(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: AlterUserScramCredentialsRequest,
) -> AlterUserScramCredentialsResponse {
    let authorized = broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::Cluster,
        "kafka-cluster",
        AclOperation::Alter,
    );

    let mut user_results: BTreeMap<String, (i16, Option<String>)> = BTreeMap::new();

    for del in req.deletions {
        let user = del.name.as_str().to_string();
        if !authorized {
            user_results.insert(
                user,
                (ResponseError::ClusterAuthorizationFailed.code(), None),
            );
            continue;
        }
        let code = match broker
            .raft
            .apply(MetadataCommand::DeleteScramCredential {
                username: user.clone(),
                mechanism: del.mechanism,
            })
            .await
        {
            Ok(_) => 0,
            Err(e) => {
                user_results.insert(
                    user,
                    (
                        ResponseError::UnknownServerError.code(),
                        Some(e.to_string()),
                    ),
                );
                continue;
            }
        };
        user_results.entry(user).or_insert((code, None));
    }

    for up in req.upsertions {
        let user = up.name.as_str().to_string();
        if !authorized {
            user_results.insert(
                user,
                (ResponseError::ClusterAuthorizationFailed.code(), None),
            );
            continue;
        }
        let Some(mech) = SaslMechanism::from_scram_code(up.mechanism) else {
            user_results.insert(
                user,
                (
                    ResponseError::UnsupportedSaslMechanism.code(),
                    Some("unsupported SCRAM mechanism".into()),
                ),
            );
            continue;
        };
        if up.iterations < 4096 || up.salt.is_empty() || up.salted_password.is_empty() {
            user_results.insert(
                user,
                (
                    ResponseError::UnacceptableCredential.code(),
                    Some(
                        "iterations must be >= 4096 with non-empty salt and salted_password".into(),
                    ),
                ),
            );
            continue;
        }
        let derived = derive_scram_from_salted_password(
            mech,
            &up.salted_password,
            up.salt.to_vec(),
            up.iterations as u32,
        );
        let rec = ScramCredentialRecord {
            username: user.clone(),
            mechanism: up.mechanism,
            iterations: up.iterations,
            salt: derived.salt,
            stored_key: derived.stored_key,
            server_key: derived.server_key,
        };
        match broker
            .raft
            .apply(MetadataCommand::UpsertScramCredential(rec))
            .await
        {
            Ok(_) => {
                user_results.entry(user).or_insert((0, None));
            }
            Err(e) => {
                user_results.insert(
                    user,
                    (
                        ResponseError::UnknownServerError.code(),
                        Some(e.to_string()),
                    ),
                );
            }
        }
    }

    let results = user_results
        .into_iter()
        .map(|(user, (code, msg))| {
            AlterUserScramCredentialsResult::default()
                .with_user(StrBytes::from_string(user))
                .with_error_code(code)
                .with_error_message(msg.map(StrBytes::from_string))
        })
        .collect();

    AlterUserScramCredentialsResponse::default()
        .with_throttle_time_ms(0)
        .with_results(results)
}
