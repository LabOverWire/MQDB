// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use crate::database::{
    CallerContext, Database, DerivedAccess, FrozenField, GranteeFrozenReferences, ListQuery,
    ReadAccess, RowScope, UpdatePrecondition, refuses_direct_access,
};
use mqdb_core::transport::{Request, Response, VaultConstraintData};
use mqdb_core::types::{
    AccessLevel, OwnershipConfig, OwnershipDecision, ScopeConfig, claim_owner_on_create,
};
use serde_json::Value;

fn value_from_unit((): ()) -> Value {
    Value::Null
}

fn value_from_vec(v: Vec<Value>) -> Value {
    Value::Array(v)
}

fn value_from_string(s: String) -> Value {
    Value::String(s)
}

impl Database {
    pub async fn execute(&self, request: Request) -> Response {
        self.execute_with_sender(
            request,
            None,
            None,
            &OwnershipConfig::default(),
            &ScopeConfig::default(),
            None,
        )
        .await
    }

    #[tracing::instrument(skip_all, fields(op = request.operation_label()))]
    pub async fn execute_with_sender(
        &self,
        request: Request,
        sender: Option<&str>,
        client_id: Option<&str>,
        ownership: &OwnershipConfig,
        scope_config: &ScopeConfig,
        vault_constraint: Option<VaultConstraintData>,
    ) -> Response {
        match &request {
            Request::Create { entity, .. }
            | Request::Read { entity, .. }
            | Request::Update { entity, .. }
            | Request::Delete { entity, .. }
            | Request::List { entity, .. }
                if refuses_direct_access(entity) =>
            {
                return mqdb_core::error::Error::Forbidden(
                    "direct access to shares is not permitted".to_string(),
                )
                .into();
            }
            _ => {}
        }
        match request {
            Request::Create { entity, data } => {
                let constraint_data = match vault_constraint {
                    Some(VaultConstraintData::Create(cd)) => Some(cd),
                    _ => None,
                };
                let (data, constraint_data) = match ownership.evaluate(&entity, sender) {
                    OwnershipDecision::Check {
                        owner_field,
                        sender: uid,
                    } => {
                        let claimed =
                            claim_owner_on_create(data, owner_field, uid).and_then(|data| {
                                constraint_data
                                    .map(|cd| claim_owner_on_create(cd, owner_field, uid))
                                    .transpose()
                                    .map(|cd| (data, cd))
                            });
                        match claimed {
                            Ok(claimed) => claimed,
                            Err(refusal) => {
                                return Response::error(refusal.code(), refusal.message());
                            }
                        }
                    }
                    OwnershipDecision::Derive {
                        parent_entity,
                        fk_field,
                        sender: uid,
                    } => {
                        if let Err(e) = self
                            .check_derived_create(&data, parent_entity, fk_field, uid, ownership)
                            .await
                        {
                            return e.into();
                        }
                        (data, constraint_data)
                    }
                    OwnershipDecision::Allowed => (data, constraint_data),
                };
                match self
                    .create(
                        entity,
                        data,
                        constraint_data,
                        sender,
                        client_id,
                        scope_config,
                    )
                    .await
                {
                    Ok(v) => Response::ok(v),
                    Err(e) => e.into(),
                }
            }
            Request::Read {
                entity,
                id,
                includes,
                projection,
            } => {
                if let Err(e) = self
                    .check_read_access(&entity, &id, sender, ownership)
                    .await
                {
                    return e.into();
                }
                let access = ReadAccess { sender, ownership };
                match self
                    .read_as(entity, id, includes, projection, Some(&access))
                    .await
                {
                    Ok(v) => Response::ok(v),
                    Err(e) => e.into(),
                }
            }
            Request::Update {
                entity,
                id,
                fields,
                expected_version,
            } => {
                let (frozen_field, checked_owner) = match ownership.evaluate(&entity, sender) {
                    OwnershipDecision::Check {
                        owner_field,
                        sender: uid,
                    } => {
                        if let Err(e) = self
                            .check_access(&entity, &id, owner_field, uid, AccessLevel::Edit)
                            .await
                        {
                            return e.into();
                        }
                        (
                            Some(FrozenField::Owner(owner_field)),
                            Some((owner_field, uid)),
                        )
                    }
                    OwnershipDecision::Derive {
                        parent_entity,
                        fk_field,
                        sender: uid,
                    } => {
                        if let Err(e) = self
                            .check_derived_access(
                                &DerivedAccess {
                                    child_entity: &entity,
                                    child_id: &id,
                                    parent_entity,
                                    fk_field,
                                    sender: uid,
                                    required: AccessLevel::Edit,
                                },
                                ownership,
                            )
                            .await
                        {
                            return e.into();
                        }
                        (Some(FrozenField::DerivedParent(fk_field)), None)
                    }
                    OwnershipDecision::Allowed => (None, None),
                };
                let reference_fields = match checked_owner {
                    Some(_) => self.self_reference_fields(&entity).await,
                    None => Vec::new(),
                };
                let grantee_frozen_references =
                    checked_owner.map(|(owner_field, uid)| GranteeFrozenReferences {
                        owner_field,
                        sender: uid,
                        reference_fields: &reference_fields,
                    });
                let update_constraint = match vault_constraint {
                    Some(VaultConstraintData::Update(new_data, old_data)) => {
                        Some((new_data, old_data))
                    }
                    _ => None,
                };
                let caller = CallerContext {
                    sender,
                    client_id,
                    scope_config,
                };
                match self
                    .update_with_precondition(
                        entity,
                        id,
                        fields,
                        update_constraint,
                        UpdatePrecondition {
                            expected_version,
                            frozen_field,
                            grantee_frozen_references,
                        },
                        &caller,
                    )
                    .await
                {
                    Ok(v) => Response::ok(v),
                    Err(e) => e.into(),
                }
            }
            Request::Delete {
                entity,
                id,
                expected_version,
            } => {
                match ownership.evaluate(&entity, sender) {
                    OwnershipDecision::Check {
                        owner_field,
                        sender: uid,
                    } => {
                        if let Err(e) = self.check_ownership(&entity, &id, owner_field, uid) {
                            return e.into();
                        }
                    }
                    OwnershipDecision::Derive {
                        parent_entity,
                        fk_field,
                        sender: uid,
                    } => {
                        if let Err(e) = self
                            .check_derived_access(
                                &DerivedAccess {
                                    child_entity: &entity,
                                    child_id: &id,
                                    parent_entity,
                                    fk_field,
                                    sender: uid,
                                    required: AccessLevel::Edit,
                                },
                                ownership,
                            )
                            .await
                        {
                            return e.into();
                        }
                    }
                    OwnershipDecision::Allowed => {}
                }
                let caller = CallerContext {
                    sender,
                    client_id,
                    scope_config,
                };
                match self
                    .delete_with_expected(
                        entity.clone(),
                        id.clone(),
                        &caller,
                        ownership,
                        expected_version,
                    )
                    .await
                {
                    Ok(cascade_deleted) => {
                        let removed = std::iter::once((entity, id.clone())).chain(cascade_deleted);
                        for (removed_entity, removed_id) in removed {
                            self.clear_grants_of_removed(
                                &removed_entity,
                                &removed_id,
                                sender,
                                ownership,
                            )
                            .await;
                        }
                        Response::ok(serde_json::json!({
                            "id": id,
                            "deleted": true
                        }))
                    }
                    Err(e) => e.into(),
                }
            }
            Request::List {
                entity,
                mut filters,
                sort,
                pagination,
                includes,
                projection,
            } => {
                if let Err(e) = self
                    .validate_list_fields(&entity, &filters, &sort, projection.as_deref())
                    .await
                {
                    return e.into();
                }
                let scope = match ownership.evaluate(&entity, sender) {
                    OwnershipDecision::Check {
                        owner_field,
                        sender: uid,
                    } => {
                        filters.push(mqdb_core::Filter::new(
                            owner_field.to_string(),
                            mqdb_core::FilterOp::Eq,
                            Value::String(uid.to_string()),
                        ));
                        RowScope::All
                    }
                    OwnershipDecision::Derive {
                        parent_entity,
                        fk_field,
                        sender: uid,
                    } => match self.visible_children(parent_entity, fk_field, uid, ownership) {
                        Ok(children) => RowScope::VisibleChildren(children),
                        Err(e) => return e.into(),
                    },
                    OwnershipDecision::Allowed => RowScope::All,
                };
                let query = ListQuery {
                    entity,
                    filters,
                    sort,
                    pagination,
                    includes,
                    projection,
                };
                let access = ReadAccess { sender, ownership };
                match self.list_scoped(query, scope, Some(&access)).await {
                    Ok(v) => Response::ok(value_from_vec(v)),
                    Err(e) => e.into(),
                }
            }
            Request::Subscribe {
                pattern,
                entity,
                share_group,
                mode,
            } => match (share_group, mode) {
                (Some(group), Some(m)) => {
                    match self
                        .subscribe_shared(pattern, entity, group, m, sender)
                        .await
                    {
                        Ok(result) => Response::ok(serde_json::json!({
                            "id": result.id,
                            "assigned_partitions": result.assigned_partitions
                        })),
                        Err(e) => e.into(),
                    }
                }
                _ => match self.subscribe(pattern, entity, sender).await {
                    Ok(id) => Response::ok(value_from_string(id)),
                    Err(e) => e.into(),
                },
            },
            Request::Unsubscribe { id } => match self.unsubscribe(&id, sender, ownership).await {
                Ok(()) => Response::ok(value_from_unit(())),
                Err(e) => e.into(),
            },
            Request::Share {
                entity,
                id,
                grantee,
                grantee_key,
                grantee_email,
                permission,
                cascade,
            } => {
                let grantee_id = crate::database::GranteeIdentity {
                    key: grantee_key.as_deref().unwrap_or(grantee.as_str()),
                    resolved: (!grantee.trim().is_empty()).then_some(grantee.as_str()),
                    display: grantee_email.as_deref(),
                };
                match self
                    .share_grant(
                        &entity,
                        &id,
                        grantee_id,
                        &permission,
                        crate::database::ShareActor { sender, ownership },
                        cascade,
                    )
                    .await
                {
                    Ok(v) => Response::ok(v),
                    Err(e) => e.into(),
                }
            }
            Request::Unshare {
                entity,
                id,
                grantee,
                grantee_key,
                cascade,
            } => {
                let grantee_id = crate::database::GranteeIdentity {
                    key: &grantee,
                    resolved: grantee_key.as_deref(),
                    display: None,
                };
                match self
                    .share_revoke(
                        &entity,
                        &id,
                        grantee_id,
                        crate::database::ShareActor { sender, ownership },
                        cascade,
                    )
                    .await
                {
                    Ok(v) => Response::ok(v),
                    Err(e) => e.into(),
                }
            }
            Request::Shares { entity, id } => {
                match self
                    .list_resource_shares(&entity, &id, sender, ownership)
                    .await
                {
                    Ok(v) => Response::ok(value_from_vec(v)),
                    Err(e) => e.into(),
                }
            }
            Request::Shared { entity } => match self.list_shared_with(&entity, sender).await {
                Ok(v) => Response::ok(value_from_vec(v)),
                Err(e) => e.into(),
            },
        }
    }
}
