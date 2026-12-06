//! Golden positions for `compute_layout` over a fixed schema, through the public
//! API only. The values were recorded from the layout before it was moved onto
//! the shared `dbflux_diagram` layout, so any drift in node placement, sizes or
//! edge anchors fails here.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use dbflux_core::{
    CollectionPresentation, ColumnInfo, ForeignKeyInfo, IndexData, IndexInfo, TableInfo,
};
use dbflux_schema_viz::graph::SchemaGraph;
use dbflux_schema_viz::layout::{LayoutFormat, LayoutResult, compute_layout};

fn column(name: &str, type_name: &str, primary: bool) -> ColumnInfo {
    ColumnInfo {
        name: name.to_owned(),
        type_name: type_name.to_owned(),
        nullable: !primary,
        is_primary_key: primary,
        default_value: None,
        enum_values: None,
    }
}

fn foreign_key(column_name: &str, referenced: &str, schema: Option<&str>) -> ForeignKeyInfo {
    ForeignKeyInfo {
        name: format!("fk_{column_name}_{referenced}"),
        columns: vec![column_name.to_owned()],
        referenced_table: referenced.to_owned(),
        referenced_schema: schema.map(str::to_owned),
        referenced_columns: vec!["id".to_owned()],
        on_delete: None,
        on_update: None,
    }
}

fn table(
    name: &str,
    schema: Option<&str>,
    extra_columns: &[&str],
    references: &[(&str, &str)],
    indexed: bool,
) -> TableInfo {
    let mut columns = vec![column("id", "integer", true)];
    columns.extend(extra_columns.iter().map(|name| column(name, "text", false)));
    columns.extend(
        references
            .iter()
            .map(|(column_name, _)| column(column_name, "integer", false)),
    );

    let foreign_keys: Vec<ForeignKeyInfo> = references
        .iter()
        .map(|(column_name, referenced)| foreign_key(column_name, referenced, schema))
        .collect();

    TableInfo {
        name: name.to_owned(),
        schema: schema.map(str::to_owned),
        columns: Some(columns),
        indexes: indexed.then(|| {
            IndexData::Relational(vec![IndexInfo {
                name: format!("{name}_lookup_idx"),
                columns: vec!["id".to_owned()],
                is_unique: true,
                is_primary: false,
            }])
        }),
        foreign_keys: (!foreign_keys.is_empty()).then_some(foreign_keys),
        constraints: None,
        sample_fields: None,
        storage_hints: None,
        presentation: CollectionPresentation::default(),
        child_items: None,
        pseudo_columns: Box::default(),
    }
}

/// Orders, customers, a cycle (ring_a -> ring_b -> ring_c -> ring_a), a self
/// reference, a wide table, an isolated table and tables with an index.
fn fixture() -> SchemaGraph {
    SchemaGraph::build(&[
        table("customers", Some("public"), &["name", "email"], &[], true),
        table(
            "orders",
            Some("public"),
            &["status"],
            &[("customer_id", "customers")],
            false,
        ),
        table(
            "order_items",
            Some("public"),
            &["quantity", "unit_price_with_a_long_column_name"],
            &[("order_id", "orders"), ("product_id", "products")],
            true,
        ),
        table("products", Some("public"), &["sku", "title"], &[], false),
        table(
            "employees",
            None,
            &["name"],
            &[("manager_id", "employees")],
            false,
        ),
        table("ring_a", None, &[], &[("next_id", "ring_b")], false),
        table("ring_b", None, &[], &[("next_id", "ring_c")], false),
        table("ring_c", None, &[], &[("next_id", "ring_a")], false),
        table(
            "a_table_with_an_extremely_long_name_that_needs_a_wide_card_to_read",
            None,
            &["col"],
            &[("customer_id", "customers")],
            false,
        ),
        table("isolated", None, &["note"], &[], false),
    ])
}

fn dump(graph: &SchemaGraph, layout: &LayoutResult) -> String {
    let mut lines: Vec<String> = graph
        .nodes()
        .map(|(index, node)| {
            let placed = layout.nodes.get(&index).expect("every node is placed");
            let label = match &node.id.schema {
                Some(schema) => format!("{schema}.{}", node.id.name),
                None => node.id.name.clone(),
            };
            format!(
                "node {label} x={} y={} w={} h={}",
                placed.x, placed.y, placed.width, placed.height
            )
        })
        .collect();
    lines.sort();

    let name_of = |index| graph.node_weight(index).expect("node").id.name.clone();
    let mut edges: Vec<String> = layout
        .edges
        .iter()
        .map(|edge| {
            format!(
                "edge {}->{} from=({}, {}) to=({}, {})",
                name_of(edge.from_node),
                name_of(edge.to_node),
                edge.from_anchor.0,
                edge.from_anchor.1,
                edge.to_anchor.0,
                edge.to_anchor.1
            )
        })
        .collect();
    edges.sort();
    lines.extend(edges);
    lines.push(format!(
        "total w={} h={}",
        layout.total_width, layout.total_height
    ));
    lines.join("\n")
}

fn render(
    format: LayoutFormat,
    focal: Option<(&str, Option<&str>)>,
    show_types: bool,
    show_indexes: bool,
) -> String {
    let graph = fixture();
    let layout = compute_layout(&graph, format, focal, show_types, show_indexes);
    dump(&graph, &layout)
}

const LEFT_RIGHT_TYPES: &str = r#"node a_table_with_an_extremely_long_name_that_needs_a_wide_card_to_read x=0 y=0 w=520 h=106
node employees x=0 y=170 w=218 h=106
node isolated x=0 y=340 w=200 h=82
node public.customers x=937 y=0 w=229 h=106
node public.order_items x=0 y=486 w=386 h=154
node public.orders x=616 y=0 w=225 h=106
node public.products x=616 y=170 w=221 h=106
node ring_a x=0 y=704 w=200 h=82
node ring_b x=616 y=340 w=200 h=82
node ring_c x=937 y=170 w=200 h=82
edge employees->employees from=(218, 223) to=(0, 223)
edge order_items->orders from=(386, 563) to=(616, 53)
edge order_items->products from=(386, 563) to=(616, 223)
edge orders->customers from=(841, 53) to=(937, 53)
edge ring_a->ring_b from=(200, 745) to=(616, 381)
edge ring_b->ring_c from=(816, 381) to=(937, 211)
edge ring_c->ring_a from=(1137, 211) to=(0, 745)
total w=1166 h=786"#;

const LEFT_RIGHT_INDEXES: &str = r#"node a_table_with_an_extremely_long_name_that_needs_a_wide_card_to_read x=0 y=0 w=520 h=106
node employees x=0 y=170 w=200 h=106
node isolated x=0 y=340 w=200 h=82
node public.customers x=933 y=0 w=229 h=144
node public.order_items x=0 y=486 w=322 h=192
node public.orders x=616 y=0 w=205 h=106
node public.products x=616 y=170 w=221 h=106
node ring_a x=0 y=742 w=200 h=82
node ring_b x=616 y=340 w=200 h=82
node ring_c x=933 y=208 w=200 h=82
edge employees->employees from=(200, 223) to=(0, 223)
edge order_items->orders from=(322, 582) to=(616, 53)
edge order_items->products from=(322, 582) to=(616, 223)
edge orders->customers from=(821, 53) to=(933, 72)
edge ring_a->ring_b from=(200, 783) to=(616, 381)
edge ring_b->ring_c from=(816, 381) to=(933, 249)
edge ring_c->ring_a from=(1133, 249) to=(0, 783)
total w=1162 h=824"#;

const COMPACT: &str = r#"node a_table_with_an_extremely_long_name_that_needs_a_wide_card_to_read x=0 y=0 w=520 h=106
node employees x=1136 y=0 w=218 h=106
node isolated x=1704 y=0 w=200 h=82
node public.customers x=568 y=0 w=229 h=144
node public.order_items x=0 y=192 w=386 h=192
node public.orders x=568 y=192 w=225 h=106
node public.products x=1136 y=192 w=221 h=106
node ring_a x=1704 y=192 w=200 h=82
node ring_b x=0 y=432 w=200 h=82
node ring_c x=568 y=432 w=200 h=82
edge employees->employees from=(1354, 53) to=(1136, 53)
edge order_items->orders from=(386, 288) to=(568, 245)
edge order_items->products from=(386, 288) to=(1136, 245)
edge orders->customers from=(793, 245) to=(568, 72)
edge ring_a->ring_b from=(1904, 233) to=(0, 473)
edge ring_b->ring_c from=(200, 473) to=(568, 473)
edge ring_c->ring_a from=(768, 473) to=(1704, 233)
total w=2272 h=514"#;

const SNOWFLAKE: &str = r#"node a_table_with_an_extremely_long_name_that_needs_a_wide_card_to_read x=0 y=850 w=520 h=106
node employees x=568 y=850 w=218 h=106
node isolated x=1136 y=850 w=200 h=82
node public.customers x=385.5 y=47 w=229 h=106
node public.order_items x=307 y=623 w=386 h=154
node public.orders x=387.5 y=347 w=225 h=106
node public.products x=1704 y=850 w=221 h=106
node ring_a x=0 y=1004 w=200 h=82
node ring_b x=568 y=1004 w=200 h=82
node ring_c x=1136 y=1004 w=200 h=82
edge employees->employees from=(786, 903) to=(568, 903)
edge order_items->orders from=(693, 700) to=(387.5, 400)
edge order_items->products from=(693, 700) to=(1704, 903)
edge orders->customers from=(612.5, 400) to=(385.5, 100)
edge ring_a->ring_b from=(200, 1045) to=(568, 1045)
edge ring_b->ring_c from=(768, 1045) to=(1136, 1045)
edge ring_c->ring_a from=(1336, 1045) to=(0, 1045)
total w=2025 h=1186"#;

const SNOWFLAKE_NO_FOCAL: &str = r#"node a_table_with_an_extremely_long_name_that_needs_a_wide_card_to_read x=0 y=0 w=520 h=106
node employees x=0 y=170 w=218 h=106
node isolated x=0 y=340 w=200 h=82
node public.customers x=937 y=0 w=229 h=106
node public.order_items x=0 y=486 w=386 h=154
node public.orders x=616 y=0 w=225 h=106
node public.products x=616 y=170 w=221 h=106
node ring_a x=0 y=704 w=200 h=82
node ring_b x=616 y=340 w=200 h=82
node ring_c x=937 y=170 w=200 h=82
edge employees->employees from=(218, 223) to=(0, 223)
edge order_items->orders from=(386, 563) to=(616, 53)
edge order_items->products from=(386, 563) to=(616, 223)
edge orders->customers from=(841, 53) to=(937, 53)
edge ring_a->ring_b from=(200, 745) to=(616, 381)
edge ring_b->ring_c from=(816, 381) to=(937, 211)
edge ring_c->ring_a from=(1137, 211) to=(0, 745)
total w=1166 h=786"#;

const SNOWFLAKE_MISSING_FOCAL: &str = r#"node a_table_with_an_extremely_long_name_that_needs_a_wide_card_to_read x=0 y=0 w=520 h=106
node employees x=0 y=170 w=218 h=106
node isolated x=0 y=340 w=200 h=82
node public.customers x=937 y=0 w=229 h=144
node public.order_items x=0 y=486 w=386 h=192
node public.orders x=616 y=0 w=225 h=106
node public.products x=616 y=170 w=221 h=106
node ring_a x=0 y=742 w=200 h=82
node ring_b x=616 y=340 w=200 h=82
node ring_c x=937 y=208 w=200 h=82
edge employees->employees from=(218, 223) to=(0, 223)
edge order_items->orders from=(386, 582) to=(616, 53)
edge order_items->products from=(386, 582) to=(616, 223)
edge orders->customers from=(841, 53) to=(937, 72)
edge ring_a->ring_b from=(200, 783) to=(616, 381)
edge ring_b->ring_c from=(816, 381) to=(937, 249)
edge ring_c->ring_a from=(1137, 249) to=(0, 783)
total w=1166 h=824"#;

#[test]
fn left_right_with_types_keeps_its_positions() {
    assert_eq!(
        render(LayoutFormat::LeftRight, None, true, false),
        LEFT_RIGHT_TYPES
    );
}

#[test]
fn left_right_with_indexes_keeps_its_positions() {
    assert_eq!(
        render(LayoutFormat::LeftRight, None, false, true),
        LEFT_RIGHT_INDEXES
    );
}

#[test]
fn compact_keeps_its_positions() {
    assert_eq!(render(LayoutFormat::Compact, None, true, true), COMPACT);
}

#[test]
fn snowflake_with_a_focal_table_keeps_its_positions() {
    assert_eq!(
        render(
            LayoutFormat::Snowflake,
            Some(("orders", Some("public"))),
            true,
            false
        ),
        SNOWFLAKE
    );
}

#[test]
fn snowflake_without_a_focal_table_falls_back_to_left_right() {
    assert_eq!(
        render(LayoutFormat::Snowflake, None, true, false),
        SNOWFLAKE_NO_FOCAL
    );
}

#[test]
fn snowflake_with_a_missing_focal_table_falls_back_to_left_right() {
    assert_eq!(
        render(LayoutFormat::Snowflake, Some(("nope", None)), true, true),
        SNOWFLAKE_MISSING_FOCAL
    );
}
