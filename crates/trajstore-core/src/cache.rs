//! One FIFO budget for decoded pages and validated, immutable nodes.
use crate::{format::Page, node::Node};
use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
};
use uuid::Uuid;

#[derive(Clone, Copy)]
enum Key {
    Page(Uuid, u64),
    Node(u64),
}

struct Entry<T> {
    value: Arc<T>,
    bytes: usize,
}

#[derive(Default)]
pub(crate) struct ReadCache {
    pages: HashMap<(Uuid, u64), Entry<Page>>,
    nodes: HashMap<u64, Entry<Node>>,
    fifo: VecDeque<Key>,
    pub(crate) bytes: usize,
}

impl ReadCache {
    pub fn clear(&mut self) {
        self.pages.clear();
        self.nodes.clear();
        self.fifo.clear();
        self.bytes = 0;
    }

    pub fn page(&self, file: Uuid, page: u64) -> Option<Arc<Page>> {
        self.pages.get(&(file, page)).map(|e| e.value.clone())
    }

    pub fn node(&self, id: u64) -> Option<Arc<Node>> {
        self.nodes.get(&id).map(|e| e.value.clone())
    }

    pub fn page_bytes(&self) -> usize {
        self.pages.values().map(|e| e.bytes).sum()
    }

    // Oversized entries bypass the cache. This is an eviction budget, never an
    // input-size limit. Arcs held by the active operation can outlive eviction.
    fn reserve(&mut self, bytes: usize, budget: usize) -> bool {
        if bytes > budget {
            return false;
        }
        while self.bytes > budget - bytes {
            let removed = match self.fifo.pop_front().expect("cache accounting") {
                Key::Page(file, page) => self.pages.remove(&(file, page)).unwrap().bytes,
                Key::Node(id) => self.nodes.remove(&id).unwrap().bytes,
            };
            self.bytes -= removed;
        }
        self.bytes += bytes;
        true
    }

    pub fn insert_page(&mut self, file: Uuid, number: u64, page: Arc<Page>, budget: usize) {
        let bytes = page.memory_bytes().saturating_add(128);
        if self.reserve(bytes, budget) {
            self.pages
                .insert((file, number), Entry { value: page, bytes });
            self.fifo.push_back(Key::Page(file, number));
        }
    }

    pub fn insert_node(&mut self, node: Arc<Node>, budget: usize) {
        let bytes = node.memory_bytes().saturating_add(128);
        if self.reserve(bytes, budget) {
            let id = node.id;
            self.nodes.insert(id, Entry { value: node, bytes });
            self.fifo.push_back(Key::Node(id));
        }
    }
}
