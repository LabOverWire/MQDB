// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::protocol::ListingDigest;
use super::{PartitionId, session_partition};
use mqtt5::{parse_shared_subscription, topic_matches_filter};
use std::collections::{BTreeSet, HashMap};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscriptionType {
    Mqtt,
    Db,
}

impl SubscriptionType {
    #[must_use]
    pub fn code(self) -> u8 {
        match self {
            Self::Mqtt => 0,
            Self::Db => 1,
        }
    }

    #[must_use]
    pub fn from_code(code: u8) -> Self {
        match code {
            1 => Self::Db,
            _ => Self::Mqtt,
        }
    }
}

fn digest_term(pattern: &str, subscriber: &WildcardSubscriber) -> u64 {
    ListingDigest::pattern_term(
        &subscriber.client_id,
        pattern,
        subscriber.qos,
        subscriber.subscription_type.code(),
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WildcardSubscriber {
    pub client_id: String,
    pub client_partition: PartitionId,
    pub qos: u8,
    pub subscription_type: SubscriptionType,
}

impl WildcardSubscriber {
    #[must_use]
    pub fn mqtt(client_id: &str, qos: u8) -> Self {
        let partition = session_partition(client_id);
        Self {
            client_id: client_id.to_string(),
            client_partition: partition,
            qos,
            subscription_type: SubscriptionType::Mqtt,
        }
    }

    #[must_use]
    pub fn db(client_id: &str, qos: u8) -> Self {
        let partition = session_partition(client_id);
        Self {
            client_id: client_id.to_string(),
            client_partition: partition,
            qos,
            subscription_type: SubscriptionType::Db,
        }
    }
}

#[derive(Debug, Default)]
struct TrieNode {
    children: HashMap<String, TrieNode>,
    single_wildcard: Option<Box<TrieNode>>,
    multi_wildcard: Option<Box<TrieNode>>,
    subscribers: Vec<WildcardSubscriber>,
}

impl TrieNode {
    fn new() -> Self {
        Self::default()
    }
}

#[derive(Debug, Default)]
pub struct TopicTrie {
    root: TrieNode,
    pattern_count: usize,
    shared_patterns: BTreeSet<String>,
    patterns_by_client: HashMap<String, BTreeSet<String>>,
    digest_by_client: HashMap<String, u64>,
}

impl TopicTrie {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, pattern: &str, subscriber: WildcardSubscriber) {
        let levels: Vec<&str> = pattern.split('/').collect();
        let mut node = &mut self.root;

        for level in &levels {
            node = match *level {
                "+" => node
                    .single_wildcard
                    .get_or_insert_with(|| Box::new(TrieNode::new())),
                "#" => node
                    .multi_wildcard
                    .get_or_insert_with(|| Box::new(TrieNode::new())),
                _ => node.children.entry(level.to_string()).or_default(),
            };
        }

        let new_term = digest_term(pattern, &subscriber);
        let replaced_term = match node
            .subscribers
            .iter_mut()
            .find(|s| s.client_id == subscriber.client_id)
        {
            Some(existing) => {
                let old_term = digest_term(pattern, existing);
                *existing = subscriber.clone();
                Some(old_term)
            }
            None => {
                self.patterns_by_client
                    .entry(subscriber.client_id.clone())
                    .or_default()
                    .insert(pattern.to_string());
                node.subscribers.push(subscriber.clone());
                self.pattern_count += 1;
                None
            }
        };
        let digest = self
            .digest_by_client
            .entry(subscriber.client_id)
            .or_default();
        *digest = digest
            .wrapping_sub(replaced_term.unwrap_or_default())
            .wrapping_add(new_term);
        if parse_shared_subscription(pattern).1.is_some() {
            self.shared_patterns.insert(pattern.to_string());
        }
    }

    pub fn remove(&mut self, pattern: &str, client_id: &str) -> bool {
        let term = self.find(pattern).and_then(|node| {
            node.subscribers
                .iter()
                .find(|sub| sub.client_id == client_id)
                .map(|sub| digest_term(pattern, sub))
        });
        let levels: Vec<&str> = pattern.split('/').collect();
        let removed = Self::remove_recursive(&mut self.root, &levels, 0, client_id);
        if removed {
            self.pattern_count = self.pattern_count.saturating_sub(1);
            if let Some(digest) = self.digest_by_client.get_mut(client_id) {
                *digest = digest.wrapping_sub(term.unwrap_or_default());
            }
            if let Some(patterns) = self.patterns_by_client.get_mut(client_id) {
                patterns.remove(pattern);
                if patterns.is_empty() {
                    self.patterns_by_client.remove(client_id);
                    self.digest_by_client.remove(client_id);
                }
            }
            if self.shared_patterns.contains(pattern)
                && self
                    .find(pattern)
                    .is_none_or(|node| node.subscribers.is_empty())
            {
                self.shared_patterns.remove(pattern);
            }
        }
        removed
    }

    #[must_use]
    pub fn client_digest(&self, client_id: &str) -> u64 {
        self.digest_by_client
            .get(client_id)
            .copied()
            .unwrap_or_default()
    }

    pub fn client_patterns<'a>(
        &'a self,
        client_id: &'a str,
    ) -> impl Iterator<Item = (&'a String, &'a WildcardSubscriber)> {
        self.patterns_by_client
            .get(client_id)
            .into_iter()
            .flatten()
            .filter_map(move |pattern| {
                self.find(pattern)?
                    .subscribers
                    .iter()
                    .find(|sub| sub.client_id == client_id)
                    .map(|sub| (pattern, sub))
            })
    }

    pub fn client_subscriptions<'a>(
        &'a self,
        client_id: &'a str,
    ) -> Vec<(String, &'a WildcardSubscriber)> {
        self.client_patterns(client_id)
            .map(|(pattern, sub)| (pattern.clone(), sub))
            .collect()
    }

    fn find(&self, pattern: &str) -> Option<&TrieNode> {
        pattern
            .split('/')
            .try_fold(&self.root, |node, level| match level {
                "+" => node.single_wildcard.as_deref(),
                "#" => node.multi_wildcard.as_deref(),
                _ => node.children.get(level),
            })
    }

    fn remove_recursive(
        node: &mut TrieNode,
        levels: &[&str],
        depth: usize,
        client_id: &str,
    ) -> bool {
        if depth == levels.len() {
            let len_before = node.subscribers.len();
            node.subscribers.retain(|s| s.client_id != client_id);
            return node.subscribers.len() != len_before;
        }

        let level = levels[depth];
        match level {
            "+" => {
                if let Some(ref mut child) = node.single_wildcard {
                    Self::remove_recursive(child, levels, depth + 1, client_id)
                } else {
                    false
                }
            }
            "#" => {
                if let Some(ref mut child) = node.multi_wildcard {
                    Self::remove_recursive(child, levels, depth + 1, client_id)
                } else {
                    false
                }
            }
            _ => {
                if let Some(child) = node.children.get_mut(level) {
                    Self::remove_recursive(child, levels, depth + 1, client_id)
                } else {
                    false
                }
            }
        }
    }

    #[must_use]
    pub fn match_topic(&self, topic: &str) -> Vec<&WildcardSubscriber> {
        let levels: Vec<&str> = topic.split('/').collect();
        let mut matches = Vec::new();
        if topic.starts_with('$') {
            if let Some(child) = self.root.children.get(levels[0]) {
                Self::match_recursive(child, &levels, 1, &mut matches);
            }
        } else {
            Self::match_recursive(&self.root, &levels, 0, &mut matches);
        }
        matches
    }

    fn match_recursive<'a>(
        node: &'a TrieNode,
        levels: &[&str],
        depth: usize,
        matches: &mut Vec<&'a WildcardSubscriber>,
    ) {
        if let Some(ref multi) = node.multi_wildcard {
            matches.extend(multi.subscribers.iter());
        }

        if depth == levels.len() {
            matches.extend(node.subscribers.iter());
            return;
        }

        let level = levels[depth];

        if let Some(child) = node.children.get(level) {
            Self::match_recursive(child, levels, depth + 1, matches);
        }

        if let Some(ref single) = node.single_wildcard {
            Self::match_recursive(single, levels, depth + 1, matches);
        }
    }

    #[must_use]
    pub fn match_shared(&self, topic: &str) -> Vec<(&str, &str, &WildcardSubscriber)> {
        self.shared_patterns
            .iter()
            .filter_map(|pattern| match parse_shared_subscription(pattern) {
                (filter, Some(group)) if topic_matches_filter(topic, filter) => {
                    self.find(pattern).map(|node| (group, filter, node))
                }
                _ => None,
            })
            .flat_map(|(group, filter, node)| {
                node.subscribers
                    .iter()
                    .map(move |subscriber| (group, filter, subscriber))
            })
            .collect()
    }

    #[must_use]
    pub fn pattern_count(&self) -> usize {
        self.pattern_count
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.pattern_count == 0
    }

    #[must_use]
    pub fn all_subscriptions(&self) -> Vec<(String, &WildcardSubscriber)> {
        let mut result = Vec::new();
        Self::collect_subscriptions(&self.root, None, &mut result);
        result
    }

    fn collect_subscriptions<'a>(
        node: &'a TrieNode,
        current_pattern: Option<&str>,
        result: &mut Vec<(String, &'a WildcardSubscriber)>,
    ) {
        for subscriber in &node.subscribers {
            result.push((current_pattern.unwrap_or_default().to_string(), subscriber));
        }

        for (segment, child) in &node.children {
            let pattern = Self::child_pattern(current_pattern, segment);
            Self::collect_subscriptions(child, Some(&pattern), result);
        }

        if let Some(ref single) = node.single_wildcard {
            let pattern = Self::child_pattern(current_pattern, "+");
            Self::collect_subscriptions(single, Some(&pattern), result);
        }

        if let Some(ref multi) = node.multi_wildcard {
            let pattern = Self::child_pattern(current_pattern, "#");
            Self::collect_subscriptions(multi, Some(&pattern), result);
        }
    }

    fn child_pattern(current_pattern: Option<&str>, segment: &str) -> String {
        match current_pattern {
            Some(prefix) => format!("{prefix}/{segment}"),
            None => segment.to_string(),
        }
    }

    pub fn clear_for_partition(&mut self, partition: PartitionId) -> usize {
        let subscriptions_to_remove: Vec<(String, String)> = self
            .all_subscriptions()
            .iter()
            .filter(|(_, sub)| sub.client_partition == partition)
            .map(|(pattern, sub)| (pattern.clone(), sub.client_id.clone()))
            .collect();

        let mut removed = 0;
        for (pattern, client_id) in subscriptions_to_remove {
            if self.remove(&pattern, &client_id) {
                removed += 1;
            }
        }
        removed
    }
}

#[must_use]
pub fn is_wildcard_pattern(pattern: &str) -> bool {
    pattern.contains('+') || pattern.contains('#')
}

#[must_use]
pub fn validate_pattern(pattern: &str) -> bool {
    if pattern.is_empty() {
        return false;
    }

    let levels: Vec<&str> = pattern.split('/').collect();
    for (i, level) in levels.iter().enumerate() {
        if *level == "#" && i != levels.len() - 1 {
            return false;
        }
        if level.contains('#') && *level != "#" {
            return false;
        }
        if level.contains('+') && *level != "+" {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resubscribe_with_new_qos_replaces_the_wildcard_subscriber() {
        let mut trie = TopicTrie::new();
        trie.insert("a/+", WildcardSubscriber::mqtt("c", 0));
        trie.insert("a/+", WildcardSubscriber::mqtt("c", 2));

        let qos: Vec<u8> = trie.match_topic("a/b").iter().map(|s| s.qos).collect();
        assert_eq!(qos, [2]);
        assert_eq!(trie.pattern_count(), 1);

        let mut fresh = TopicTrie::new();
        fresh.insert("a/+", WildcardSubscriber::mqtt("c", 2));
        assert_eq!(trie.client_digest("c"), fresh.client_digest("c"));
    }

    #[test]
    fn single_level_wildcard_match() {
        let mut trie = TopicTrie::new();
        trie.insert("sensors/+/temp", WildcardSubscriber::mqtt("client1", 1));

        let matches = trie.match_topic("sensors/building1/temp");
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].client_id, "client1");

        let matches = trie.match_topic("sensors/building2/temp");
        assert_eq!(matches.len(), 1);

        let matches = trie.match_topic("sensors/temp");
        assert_eq!(matches.len(), 0);

        let matches = trie.match_topic("sensors/a/b/temp");
        assert_eq!(matches.len(), 0);
    }

    #[test]
    fn multi_level_wildcard_match() {
        let mut trie = TopicTrie::new();
        trie.insert("sensors/#", WildcardSubscriber::mqtt("client1", 1));

        let matches = trie.match_topic("sensors");
        assert_eq!(matches.len(), 1);

        let matches = trie.match_topic("sensors/temp");
        assert_eq!(matches.len(), 1);

        let matches = trie.match_topic("sensors/building1/temp");
        assert_eq!(matches.len(), 1);

        let matches = trie.match_topic("sensors/a/b/c/d");
        assert_eq!(matches.len(), 1);

        let matches = trie.match_topic("actuators/fan");
        assert_eq!(matches.len(), 0);
    }

    #[test]
    fn exact_match_takes_priority() {
        let mut trie = TopicTrie::new();
        trie.insert("sensors/temp", WildcardSubscriber::mqtt("exact", 1));
        trie.insert("sensors/+", WildcardSubscriber::mqtt("single", 1));
        trie.insert("sensors/#", WildcardSubscriber::mqtt("multi", 1));

        let matches = trie.match_topic("sensors/temp");
        assert_eq!(matches.len(), 3);

        let client_ids: Vec<&str> = matches.iter().map(|s| s.client_id.as_str()).collect();
        assert!(client_ids.contains(&"exact"));
        assert!(client_ids.contains(&"single"));
        assert!(client_ids.contains(&"multi"));
    }

    #[test]
    fn remove_subscription() {
        let mut trie = TopicTrie::new();
        trie.insert("sensors/+/temp", WildcardSubscriber::mqtt("client1", 1));
        trie.insert("sensors/+/temp", WildcardSubscriber::mqtt("client2", 1));

        assert_eq!(trie.pattern_count(), 2);

        let removed = trie.remove("sensors/+/temp", "client1");
        assert!(removed);
        assert_eq!(trie.pattern_count(), 1);

        let matches = trie.match_topic("sensors/building1/temp");
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].client_id, "client2");
    }

    #[test]
    fn is_wildcard_pattern_detection() {
        assert!(is_wildcard_pattern("sensors/+/temp"));
        assert!(is_wildcard_pattern("sensors/#"));
        assert!(is_wildcard_pattern("+/temp"));
        assert!(is_wildcard_pattern("#"));

        assert!(!is_wildcard_pattern("sensors/temp"));
        assert!(!is_wildcard_pattern("sensors/building1/temp"));
    }

    #[test]
    fn validate_pattern_checks() {
        assert!(validate_pattern("sensors/+/temp"));
        assert!(validate_pattern("sensors/#"));
        assert!(validate_pattern("+/+/+"));
        assert!(validate_pattern("#"));
        assert!(validate_pattern("sensors/temp"));

        assert!(!validate_pattern("sensors/#/temp"));
        assert!(!validate_pattern("sensors/te+mp"));
        assert!(!validate_pattern("sensors/te#mp"));
        assert!(!validate_pattern(""));
    }

    #[test]
    fn complex_pattern_matching() {
        let mut trie = TopicTrie::new();
        trie.insert("home/+/temperature", WildcardSubscriber::mqtt("c1", 1));
        trie.insert("home/living/+", WildcardSubscriber::mqtt("c2", 1));
        trie.insert("home/#", WildcardSubscriber::mqtt("c3", 1));
        trie.insert("+/+/humidity", WildcardSubscriber::mqtt("c4", 1));

        let matches = trie.match_topic("home/living/temperature");
        let client_ids: Vec<&str> = matches.iter().map(|s| s.client_id.as_str()).collect();
        assert!(client_ids.contains(&"c1"));
        assert!(client_ids.contains(&"c2"));
        assert!(client_ids.contains(&"c3"));

        let matches = trie.match_topic("home/kitchen/humidity");
        let client_ids: Vec<&str> = matches.iter().map(|s| s.client_id.as_str()).collect();
        assert!(client_ids.contains(&"c3"));
        assert!(client_ids.contains(&"c4"));
    }

    #[test]
    fn sys_topic_protection() {
        let mut trie = TopicTrie::new();
        trie.insert("#", WildcardSubscriber::mqtt("client1", 1));

        let matches = trie.match_topic("$SYS/mqdb/stats");
        assert_eq!(matches.len(), 0);
    }

    #[test]
    fn dollar_topics_match_filters_that_name_their_first_level() {
        let mut trie = TopicTrie::new();
        trie.insert("#", WildcardSubscriber::mqtt("everything", 1));
        trie.insert("+/ev/events/#", WildcardSubscriber::mqtt("any-root", 1));
        trie.insert("$DB/ev/events/#", WildcardSubscriber::mqtt("watcher", 1));
        trie.insert("$DB/+/events/r1", WildcardSubscriber::mqtt("record", 1));

        let matches = trie.match_topic("$DB/ev/events/r1");
        let mut client_ids: Vec<&str> = matches.iter().map(|s| s.client_id.as_str()).collect();
        client_ids.sort_unstable();

        assert_eq!(client_ids, ["record", "watcher"]);
    }
}
