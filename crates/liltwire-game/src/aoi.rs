//! Per-room area of interest. Coordinates and radii are integer world units.
//! The sparse grid visits occupied cells in a bounding box, then filters by
//! exact squared distance. Results use entity ID order for reproducibility.

use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, ErrorKind},
};

#[derive(Debug, Default, Eq, PartialEq)]
/// Changes in visibility relative to one observer's previous query.
pub struct Delta {
    /// Newly visible entity IDs in ascending order.
    pub entered: Vec<u64>,
    /// IDs that disappeared from the observer's visible set, in ascending order.
    pub left: Vec<u64>,
}

type Column = BTreeMap<i32, BTreeSet<u64>>;

/// Bounded spatial index for a single room using integer coordinates and sparse cells.
pub struct Grid {
    cell_size: i32,
    max_entities: usize,
    positions: BTreeMap<u64, (i32, i32)>,
    columns: BTreeMap<i32, Column>,
}

impl Grid {
    /// Require a positive cell side length and a nonzero limit on distinct entities.
    pub fn new(cell_size: i32, max_entities: usize) -> io::Result<Self> {
        if cell_size <= 0 || max_entities == 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid grid limits",
            ));
        }
        Ok(Self {
            cell_size,
            max_entities,
            positions: BTreeMap::new(),
            columns: BTreeMap::new(),
        })
    }

    fn cell(&self, x: i32, y: i32) -> (i32, i32) {
        // Floor negative coordinates so positions -1 and 0 straddle the origin.
        (x.div_euclid(self.cell_size), y.div_euclid(self.cell_size))
    }

    /// Updating an existing position never consumes an extra slot.
    pub fn upsert(&mut self, id: u64, x: i32, y: i32) -> io::Result<()> {
        if id == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        let target = self.cell(x, y);
        if let Some(&(old_x, old_y)) = self.positions.get(&id) {
            let old = self.cell(old_x, old_y);
            if old == target {
                self.positions.insert(id, (x, y));
                return Ok(());
            }
            self.unlink(id, old);
        } else if self.positions.len() >= self.max_entities {
            return Err(io::Error::new(
                ErrorKind::WouldBlock,
                "entity limit reached",
            ));
        }
        self.positions.insert(id, (x, y));
        self.columns
            .entry(target.0)
            .or_default()
            .entry(target.1)
            .or_default()
            .insert(id);
        Ok(())
    }

    /// Unlink an entity from its cell and position index. Return false for an unknown ID.
    pub fn remove(&mut self, id: u64) -> bool {
        let Some((x, y)) = self.positions.remove(&id) else {
            return false;
        };
        self.unlink(id, self.cell(x, y));
        true
    }

    fn unlink(&mut self, id: u64, (x, y): (i32, i32)) {
        let column = self.columns.get_mut(&x).expect("indexed column");
        let cell = column.get_mut(&y).expect("indexed cell");
        cell.remove(&id);
        if cell.is_empty() {
            column.remove(&y);
        }
        if column.is_empty() {
            self.columns.remove(&x);
        }
    }

    /// Include entities exactly on the boundary and exclude the observer.
    pub fn visible(&self, observer: u64, radius: u32) -> io::Result<BTreeSet<u64>> {
        let &(x, y) = self.positions.get(&observer).ok_or(ErrorKind::NotFound)?;
        let min = self.cell(
            x.saturating_sub_unsigned(radius),
            y.saturating_sub_unsigned(radius),
        );
        let max = self.cell(
            x.saturating_add_unsigned(radius),
            y.saturating_add_unsigned(radius),
        );
        // Two full-range i32 differences squared can overflow u64.
        let limit = u128::from(radius).pow(2);
        let mut visible = BTreeSet::new();
        for (_, column) in self.columns.range(min.0..=max.0) {
            for (_, cell) in column.range(min.1..=max.1) {
                for &id in cell {
                    if id == observer {
                        continue;
                    }
                    let (a, b) = self.positions[&id];
                    let dx = u128::from(a.abs_diff(x));
                    let dy = u128::from(b.abs_diff(y));
                    if dx * dx + dy * dy <= limit {
                        visible.insert(id);
                    }
                }
            }
        }
        Ok(visible)
    }

    /// Keep one caller-owned set per observer. The first call with an empty
    /// set returns all visible IDs as entered. On failure the set is unchanged.
    /// This advances the local cursor even if a later network send fails.
    /// Use acknowledged views for clients that can miss updates.
    pub fn changes(
        &self,
        observer: u64,
        radius: u32,
        previous: &mut BTreeSet<u64>,
    ) -> io::Result<Delta> {
        let current = self.visible(observer, radius)?;
        let delta = Delta {
            entered: current.difference(previous).copied().collect(),
            left: previous.difference(&current).copied().collect(),
        };
        *previous = current;
        Ok(delta)
    }
}
