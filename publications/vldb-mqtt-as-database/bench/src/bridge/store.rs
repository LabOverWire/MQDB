use std::collections::HashMap;
use std::sync::Arc;

use deadpool_postgres::Pool;
use redis::aio::MultiplexedConnection;
use serde_json::Value;
use tokio::sync::RwLock;

use super::redis_store::Reservation;
use super::{BoxError, pg, redis_store};

#[derive(Default, Clone)]
pub struct ConstraintRegistry {
    pub unique_fields: HashMap<String, Vec<Vec<String>>>,
    pub foreign_keys: HashMap<String, Vec<ForeignKey>>,
}

#[derive(Clone)]
pub struct ForeignKey {
    pub child_entity: String,
    pub child_field: String,
    pub target_entity: String,
    pub target_field: String,
    pub on_delete: String,
}

#[derive(Clone)]
pub enum Store {
    Pg {
        pool: Pool,
        constraints: Arc<RwLock<ConstraintRegistry>>,
    },
    Redis {
        conn: MultiplexedConnection,
        constraints: Arc<RwLock<ConstraintRegistry>>,
    },
}

impl Store {
    pub fn pg(pool: Pool) -> Self {
        Self::Pg {
            pool,
            constraints: Arc::new(RwLock::new(ConstraintRegistry::default())),
        }
    }

    pub fn redis(conn: MultiplexedConnection) -> Self {
        Self::Redis {
            conn,
            constraints: Arc::new(RwLock::new(ConstraintRegistry::default())),
        }
    }

    fn constraints(&self) -> &Arc<RwLock<ConstraintRegistry>> {
        match self {
            Self::Pg { constraints, .. } | Self::Redis { constraints, .. } => constraints,
        }
    }

    pub async fn insert_record(
        &self,
        id: &str,
        entity: &str,
        data: &Value,
    ) -> Result<(), BoxError> {
        let (uniques, fks) = {
            let registry = self.constraints().read().await;
            (
                registry
                    .unique_fields
                    .get(entity)
                    .cloned()
                    .unwrap_or_default(),
                registry
                    .foreign_keys
                    .get(entity)
                    .cloned()
                    .unwrap_or_default(),
            )
        };
        match self {
            Self::Pg { pool, .. } => {
                for field_set in &uniques {
                    pg_check_unique(pool, entity, field_set, data, None).await?;
                }
                check_fk_targets(self, &fks, data).await?;
                pg::insert_record(pool, id, entity, data).await
            }
            Self::Redis { conn, .. } => {
                let reserved =
                    reserve_uniques(conn, &unique_keys(entity, &uniques, data), id).await?;
                let result = match check_fk_targets(self, &fks, data).await {
                    Ok(()) => redis_store::insert_record(conn, id, entity, data).await,
                    Err(e) => Err(e),
                };
                if result.is_err() {
                    release_uniques(conn, &reserved, id).await;
                }
                result
            }
        }
    }

    pub async fn get_record(&self, entity: &str, id: &str) -> Result<Option<Value>, BoxError> {
        match self {
            Self::Pg { pool, .. } => pg::get_record(pool, entity, id).await,
            Self::Redis { conn, .. } => redis_store::get_record(conn, entity, id).await,
        }
    }

    pub async fn update_record(
        &self,
        entity: &str,
        id: &str,
        data: &Value,
    ) -> Result<bool, BoxError> {
        let uniques = self.unique_fields_of(entity).await;
        match self {
            Self::Pg { pool, .. } => {
                for field_set in &uniques {
                    pg_check_unique(pool, entity, field_set, data, Some(id)).await?;
                }
                pg::update_record(pool, entity, id, data).await
            }
            Self::Redis { conn, .. } => {
                let Some(old) = redis_store::get_record(conn, entity, id).await? else {
                    return Ok(false);
                };
                let new_keys = unique_keys(entity, &uniques, data);
                let reserved = reserve_uniques(conn, &new_keys, id).await?;
                let result = redis_store::update_record(conn, entity, id, data).await;
                if matches!(result, Ok(true)) {
                    let old_keys = unique_keys(entity, &uniques, &old);
                    release_uniques(conn, &stale_keys(&old_keys, &new_keys), id).await;
                } else {
                    release_uniques(conn, &reserved, id).await;
                }
                result
            }
        }
    }

    pub async fn delete_with_cascade(
        &self,
        entity: &str,
        id: &str,
    ) -> Result<Vec<(String, String)>, BoxError> {
        let mut visited: Vec<(String, String)> = Vec::new();
        let mut stack: Vec<(String, String)> = vec![(entity.to_string(), id.to_string())];

        while let Some((cur_entity, cur_id)) = stack.pop() {
            let registry = self.constraints().read().await;
            let child_fks: Vec<ForeignKey> = registry
                .foreign_keys
                .values()
                .flat_map(|v| v.iter().cloned())
                .filter(|fk| fk.target_entity == cur_entity && fk.on_delete == "cascade")
                .collect();
            drop(registry);

            for fk in child_fks {
                let children = self
                    .find_children(&fk.child_entity, &fk.child_field, &cur_id)
                    .await?;
                for (child_entity, child_id) in children {
                    stack.push((child_entity, child_id));
                }
            }

            let deleted = match self {
                Self::Pg { pool, .. } => pg::delete_record(pool, &cur_entity, &cur_id).await?,
                Self::Redis { conn, .. } => {
                    delete_redis_record(
                        conn,
                        &self.unique_fields_of(&cur_entity).await,
                        &cur_entity,
                        &cur_id,
                    )
                    .await?
                }
            };
            if deleted {
                visited.push((cur_entity, cur_id));
            }
        }

        Ok(visited)
    }

    async fn find_children(
        &self,
        child_entity: &str,
        child_field: &str,
        parent_id: &str,
    ) -> Result<Vec<(String, String)>, BoxError> {
        match self {
            Self::Pg { pool, .. } => {
                pg::find_children(pool, child_entity, child_field, parent_id).await
            }
            Self::Redis { conn, .. } => {
                redis_store::find_children(conn, child_entity, child_field, parent_id).await
            }
        }
    }

    async fn unique_fields_of(&self, entity: &str) -> Vec<Vec<String>> {
        self.constraints()
            .read()
            .await
            .unique_fields
            .get(entity)
            .cloned()
            .unwrap_or_default()
    }

    pub async fn list_records(&self, entity: &str, limit: i64) -> Result<Vec<Value>, BoxError> {
        match self {
            Self::Pg { pool, .. } => pg::list_records(pool, entity, limit).await,
            Self::Redis { conn, .. } => redis_store::list_records(conn, entity, limit).await,
        }
    }

    pub async fn add_unique_constraint(
        &self,
        entity: &str,
        fields: &[String],
    ) -> Result<(), BoxError> {
        let mut registry = self.constraints().write().await;
        registry
            .unique_fields
            .entry(entity.to_string())
            .or_default()
            .push(fields.to_vec());
        Ok(())
    }

    pub async fn add_fk_constraint(
        &self,
        entity: &str,
        field: &str,
        target_entity: &str,
        target_field: &str,
        on_delete: &str,
    ) -> Result<(), BoxError> {
        let mut registry = self.constraints().write().await;
        registry
            .foreign_keys
            .entry(entity.to_string())
            .or_default()
            .push(ForeignKey {
                child_entity: entity.to_string(),
                child_field: field.to_string(),
                target_entity: target_entity.to_string(),
                target_field: target_field.to_string(),
                on_delete: on_delete.to_string(),
            });
        Ok(())
    }
}

async fn pg_check_unique(
    pool: &Pool,
    entity: &str,
    fields: &[String],
    data: &Value,
    excluding_id: Option<&str>,
) -> Result<(), BoxError> {
    let values: Vec<Value> = fields
        .iter()
        .map(|f| data.get(f).cloned().unwrap_or(Value::Null))
        .collect();
    pg::check_unique(pool, entity, fields, &values, excluding_id).await
}

fn unique_keys(entity: &str, uniques: &[Vec<String>], data: &Value) -> Vec<String> {
    uniques
        .iter()
        .filter(|fields| !fields.is_empty())
        .map(|fields| redis_store::unique_key(entity, fields, data))
        .collect()
}

fn stale_keys(old_keys: &[String], new_keys: &[String]) -> Vec<String> {
    old_keys
        .iter()
        .filter(|key| !new_keys.contains(key))
        .cloned()
        .collect()
}

async fn reserve_uniques(
    conn: &MultiplexedConnection,
    keys: &[String],
    owner: &str,
) -> Result<Vec<String>, BoxError> {
    let mut reserved = Vec::with_capacity(keys.len());
    for key in keys {
        match redis_store::reserve_unique(conn, key, owner).await {
            Ok(Reservation::Taken) => reserved.push(key.clone()),
            Ok(Reservation::AlreadyHeld) => {}
            Err(e) => {
                release_uniques(conn, &reserved, owner).await;
                return Err(e);
            }
        }
    }
    Ok(reserved)
}

async fn release_uniques(conn: &MultiplexedConnection, keys: &[String], owner: &str) {
    for key in keys {
        if let Err(e) = redis_store::release_unique(conn, key, owner).await {
            tracing::warn!(key = %key, owner = %owner, error = %e, "failed to release unique reservation");
        }
    }
}

async fn delete_redis_record(
    conn: &MultiplexedConnection,
    uniques: &[Vec<String>],
    entity: &str,
    id: &str,
) -> Result<bool, BoxError> {
    let Some(old) = redis_store::get_record(conn, entity, id).await? else {
        return Ok(false);
    };
    let deleted = redis_store::delete_record(conn, entity, id).await?;
    if deleted {
        release_uniques(conn, &unique_keys(entity, uniques, &old), id).await;
    }
    Ok(deleted)
}

async fn check_fk_targets(store: &Store, fks: &[ForeignKey], data: &Value) -> Result<(), BoxError> {
    for fk in fks {
        check_fk_target(
            store,
            &fk.target_entity,
            &fk.target_field,
            &fk.child_field,
            data,
        )
        .await?;
    }
    Ok(())
}

async fn check_fk_target(
    store: &Store,
    target_entity: &str,
    target_field: &str,
    child_field: &str,
    data: &Value,
) -> Result<(), BoxError> {
    let Some(value) = data.get(child_field) else {
        return Ok(());
    };
    if value.is_null() {
        return Ok(());
    }
    match store {
        Store::Pg { pool, .. } => pg::check_fk(pool, target_entity, target_field, value).await,
        Store::Redis { conn, .. } => {
            redis_store::check_fk(conn, target_entity, target_field, value).await
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{stale_keys, unique_keys};

    fn fields(names: &[&str]) -> Vec<String> {
        names.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn unique_keys_cover_every_non_empty_field_set() {
        let uniques = vec![fields(&["email"]), fields(&[]), fields(&["org", "code"])];
        let data = json!({"id": "k1", "email": "a@x", "org": 7});
        assert_eq!(
            unique_keys("pu", &uniques, &data),
            vec!["unique:pu:email=a@x", "unique:pu:org=7:code=null"]
        );
    }

    #[test]
    fn stale_keys_drop_values_kept_by_the_update() {
        let uniques = vec![fields(&["email"]), fields(&["handle"])];
        let old = unique_keys("pu", &uniques, &json!({"email": "a@x", "handle": "h"}));
        let new = unique_keys("pu", &uniques, &json!({"email": "b@x", "handle": "h"}));
        assert_eq!(stale_keys(&old, &new), vec!["unique:pu:email=a@x"]);
    }

    #[test]
    fn stale_keys_empty_when_values_unchanged() {
        let uniques = vec![fields(&["email"])];
        let keys = unique_keys("pu", &uniques, &json!({"email": "a@x"}));
        assert!(stale_keys(&keys, &keys).is_empty());
    }
}
