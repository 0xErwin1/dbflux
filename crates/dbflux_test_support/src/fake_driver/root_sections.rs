//! The root sections a `FakeDriver` declares, so a test can exercise the
//! `RootSectionSource` seam (the sidebar and the governed MCP tools) without a
//! real cloud connection.

use std::collections::HashMap;
use std::sync::Mutex;

use dbflux_core::{DbError, RootSectionDef, RootSectionItem, RootSectionPage, RootSectionSource};

/// Declarations, paged listings and every action that ran.
#[derive(Default)]
pub(super) struct FakeRootSectionSource {
    sections: Vec<RootSectionDef>,
    pages: HashMap<String, Vec<RootSectionPage>>,
    executed: Mutex<Vec<(String, String, String)>>,
    /// When set, every listing fails the way an unreachable host does.
    listing_error: Option<String>,
}

impl FakeRootSectionSource {
    pub(super) fn new(
        sections: Vec<RootSectionDef>,
        pages: HashMap<String, Vec<RootSectionPage>>,
    ) -> Self {
        Self {
            sections,
            pages,
            executed: Mutex::new(Vec::new()),
            listing_error: None,
        }
    }

    pub(super) fn with_listing_error(mut self, message: impl Into<String>) -> Self {
        self.listing_error = Some(message.into());
        self
    }

    pub(super) fn executed(&self) -> Vec<(String, String, String)> {
        match self.executed.lock() {
            Ok(executed) => executed.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }
}

impl RootSectionSource for FakeRootSectionSource {
    fn sections(&self) -> Result<Vec<RootSectionDef>, DbError> {
        Ok(self.sections.clone())
    }

    fn list_items(
        &self,
        section_id: &str,
        page_token: Option<&str>,
    ) -> Result<RootSectionPage, DbError> {
        if let Some(message) = &self.listing_error {
            return Err(DbError::ConnectionFailed(dbflux_core::FormattedError::new(
                message.clone(),
            )));
        }

        let pages = self.pages.get(section_id).ok_or_else(|| {
            DbError::NotSupported(format!("the fake declares no section '{section_id}'"))
        })?;

        let index = match page_token {
            None => 0,
            Some(token) => token
                .strip_prefix("page-")
                .and_then(|value| value.parse::<usize>().ok())
                .ok_or_else(|| DbError::NotSupported(format!("bad page token '{token}'")))?,
        };

        pages
            .get(index)
            .cloned()
            .ok_or_else(|| DbError::NotSupported(format!("no page {index} of '{section_id}'")))
    }

    fn execute_action(
        &self,
        section_id: &str,
        item_id: &str,
        action_id: &str,
    ) -> Result<(), DbError> {
        let record = (
            section_id.to_string(),
            item_id.to_string(),
            action_id.to_string(),
        );

        match self.executed.lock() {
            Ok(mut executed) => executed.push(record),
            Err(poisoned) => poisoned.into_inner().push(record),
        }

        Ok(())
    }
}

/// One item of a fake section, for building a listing in a test.
pub fn fake_section_item(id: impl Into<String>) -> RootSectionItem {
    let id = id.into();

    RootSectionItem {
        label: id.clone(),
        id,
    }
}
