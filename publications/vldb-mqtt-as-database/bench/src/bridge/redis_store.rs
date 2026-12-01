use redis::AsyncCommands;
use redis::aio::MultiplexedConnection;
use serde_json::Value;

use super::BoxError;

pub async fn connect(url: &str) -> Result<MultiplexedConnection, BoxError> {
    let client = redis::Client::open(url)?;
    let conn = client.get_multiplexed_async_connection().await?;
    tracing::info!("Redis connected to {url}");
    Ok(conn)
}

fn record_key(entity: &str, id: &str) -> String {
    format!("record:{entity}:{id}")
}

fn entity_set_key(entity: &str) -> String {
    format!("entity:{entity}")
}

fn owned_uniques_key(entity: &str, id: &str) -> String {
    format!("uniqowned:{entity}:{id}")
}

const INSERT_SCRIPT: &str = r"
if redis.call('EXISTS', KEYS[1]) == 1 then return 'exists' end
for i = 4, #KEYS do
    local holder = redis.call('GET', KEYS[i])
    if holder and holder ~= ARGV[1] then return 'conflict' end
end
for i = 4, #KEYS do
    redis.call('SET', KEYS[i], ARGV[1])
    redis.call('SADD', KEYS[3], KEYS[i])
end
redis.call('SET', KEYS[1], ARGV[2])
redis.call('SADD', KEYS[2], ARGV[1])
return 'ok'
";

const UPDATE_SCRIPT: &str = r"
local kept = {}
for i = 4, #KEYS do
    local holder = redis.call('GET', KEYS[i])
    if holder and holder ~= ARGV[1] then return 'conflict' end
    kept[KEYS[i]] = true
end
if redis.call('EXISTS', KEYS[1]) == 0 then return 'missing' end
for _, key in ipairs(redis.call('SMEMBERS', KEYS[3])) do
    if not kept[key] then
        if redis.call('GET', key) == ARGV[1] then redis.call('DEL', key) end
        redis.call('SREM', KEYS[3], key)
    end
end
for i = 4, #KEYS do
    redis.call('SET', KEYS[i], ARGV[1])
    redis.call('SADD', KEYS[3], KEYS[i])
end
redis.call('SET', KEYS[1], ARGV[2])
return 'ok'
";

const DELETE_SCRIPT: &str = r"
if redis.call('DEL', KEYS[1]) == 0 then return 'missing' end
redis.call('SREM', KEYS[2], ARGV[1])
for _, key in ipairs(redis.call('SMEMBERS', KEYS[3])) do
    if redis.call('GET', key) == ARGV[1] then redis.call('DEL', key) end
end
redis.call('DEL', KEYS[3])
return 'ok'
";

fn script_keys(entity: &str, id: &str, unique_keys: &[String]) -> Vec<String> {
    [
        record_key(entity, id),
        entity_set_key(entity),
        owned_uniques_key(entity, id),
    ]
    .into_iter()
    .chain(unique_keys.iter().cloned())
    .collect()
}

fn write_outcome(status: &str) -> Result<bool, BoxError> {
    match status {
        "ok" => Ok(true),
        "missing" => Ok(false),
        "exists" => Err("record already exists".into()),
        "conflict" => Err("unique constraint violation".into()),
        other => Err(format!("unexpected redis script reply: {other}").into()),
    }
}

async fn run_write_script(
    conn: &MultiplexedConnection,
    script: &str,
    keys: &[String],
    args: &[&str],
) -> Result<bool, BoxError> {
    let script = redis::Script::new(script);
    let mut invocation = script.prepare_invoke();
    invocation.key(keys).arg(args);
    let status: String = invocation.invoke_async(&mut conn.clone()).await?;
    write_outcome(&status)
}

pub async fn ensure_unique_free(
    conn: &MultiplexedConnection,
    unique_keys: &[String],
    id: &str,
) -> Result<(), BoxError> {
    if unique_keys.is_empty() {
        return Ok(());
    }
    let holders: Vec<Option<String>> = conn.clone().mget(unique_keys).await?;
    if holders.iter().flatten().any(|holder| holder != id) {
        return Err("unique constraint violation".into());
    }
    Ok(())
}

pub async fn insert_record(
    conn: &MultiplexedConnection,
    id: &str,
    entity: &str,
    data: &Value,
    unique_keys: &[String],
) -> Result<(), BoxError> {
    let json = serde_json::to_string(data)?;
    run_write_script(
        conn,
        INSERT_SCRIPT,
        &script_keys(entity, id, unique_keys),
        &[id, &json],
    )
    .await?;
    Ok(())
}

pub async fn get_record(
    conn: &MultiplexedConnection,
    entity: &str,
    id: &str,
) -> Result<Option<Value>, BoxError> {
    let key = record_key(entity, id);
    let result: Option<String> = conn.clone().get(&key).await?;
    match result {
        Some(json) => Ok(Some(serde_json::from_str(&json)?)),
        None => Ok(None),
    }
}

pub async fn update_record(
    conn: &MultiplexedConnection,
    entity: &str,
    id: &str,
    data: &Value,
    unique_keys: &[String],
) -> Result<bool, BoxError> {
    let json = serde_json::to_string(data)?;
    run_write_script(
        conn,
        UPDATE_SCRIPT,
        &script_keys(entity, id, unique_keys),
        &[id, &json],
    )
    .await
}

pub async fn delete_record(
    conn: &MultiplexedConnection,
    entity: &str,
    id: &str,
) -> Result<bool, BoxError> {
    run_write_script(conn, DELETE_SCRIPT, &script_keys(entity, id, &[]), &[id]).await
}

pub async fn list_records(
    conn: &MultiplexedConnection,
    entity: &str,
    limit: i64,
) -> Result<Vec<Value>, BoxError> {
    let set_key = entity_set_key(entity);
    let ids: Vec<String> = conn.clone().smembers(&set_key).await?;

    let take_n = usize::try_from(limit).unwrap_or(usize::MAX).min(ids.len());
    if take_n == 0 {
        return Ok(Vec::new());
    }

    let keys: Vec<String> = ids[..take_n]
        .iter()
        .map(|id| record_key(entity, id))
        .collect();

    let values: Vec<Option<String>> = conn.clone().mget(&keys).await?;
    let records: Vec<Value> = values
        .into_iter()
        .flatten()
        .filter_map(|json| serde_json::from_str(&json).ok())
        .collect();

    Ok(records)
}

fn value_to_string(value: &Value) -> String {
    value
        .as_str()
        .map_or_else(|| value.to_string(), ToString::to_string)
}

pub fn unique_key(entity: &str, fields: &[String], data: &Value) -> String {
    let parts: Vec<String> = fields
        .iter()
        .map(|f| {
            format!(
                "{f}={}",
                data.get(f)
                    .map_or_else(|| "null".to_string(), value_to_string)
            )
        })
        .collect();
    format!("unique:{entity}:{}", parts.join(":"))
}

fn fk_index_key(entity: &str, field: &str, value: &Value) -> String {
    format!("fkidx:{entity}:{field}:{}", value_to_string(value))
}

pub async fn check_fk(
    conn: &MultiplexedConnection,
    target_entity: &str,
    target_field: &str,
    value: &Value,
) -> Result<(), BoxError> {
    let idx_key = fk_index_key(target_entity, target_field, value);
    let exists: bool = conn.clone().exists(&idx_key).await?;
    if exists {
        return Ok(());
    }
    let set_key = entity_set_key(target_entity);
    let ids: Vec<String> = conn.clone().smembers(&set_key).await?;
    for id in &ids {
        let key = record_key(target_entity, id);
        let stored: Option<String> = conn.clone().get(&key).await?;
        if let Some(json) = stored
            && let Ok(parsed) = serde_json::from_str::<Value>(&json)
            && parsed
                .get(target_field)
                .is_some_and(|v| value_to_string(v) == value_to_string(value))
        {
            return Ok(());
        }
    }
    Err("foreign key violation".into())
}

pub async fn find_children(
    conn: &MultiplexedConnection,
    child_entity: &str,
    child_field: &str,
    parent_id: &str,
) -> Result<Vec<(String, String)>, BoxError> {
    let set_key = entity_set_key(child_entity);
    let ids: Vec<String> = conn.clone().smembers(&set_key).await?;
    let mut matches = Vec::new();
    let target = parent_id.to_string();
    for id in ids {
        let key = record_key(child_entity, &id);
        let stored: Option<String> = conn.clone().get(&key).await?;
        if let Some(json) = stored
            && let Ok(parsed) = serde_json::from_str::<Value>(&json)
            && parsed
                .get(child_field)
                .is_some_and(|v| value_to_string(v) == target)
        {
            matches.push((child_entity.to_string(), id));
        }
    }
    Ok(matches)
}

#[cfg(test)]
mod tests {
    use super::{script_keys, write_outcome};

    #[test]
    fn script_keys_put_record_set_and_owned_keys_before_unique_keys() {
        let uniques = vec!["unique:pu:email=a@x".to_string()];
        assert_eq!(
            script_keys("pu", "k1", &uniques),
            vec![
                "record:pu:k1",
                "entity:pu",
                "uniqowned:pu:k1",
                "unique:pu:email=a@x"
            ]
        );
    }

    #[test]
    fn write_outcome_maps_script_replies() {
        assert!(matches!(write_outcome("ok"), Ok(true)));
        assert!(matches!(write_outcome("missing"), Ok(false)));
        assert_eq!(
            write_outcome("exists").map_err(|e| e.to_string()),
            Err("record already exists".to_string())
        );
        assert_eq!(
            write_outcome("conflict").map_err(|e| e.to_string()),
            Err("unique constraint violation".to_string())
        );
        assert!(write_outcome("other").is_err());
    }
}
