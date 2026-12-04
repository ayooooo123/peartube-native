fn main() {
    hyperschema::build(
        "spec/hyperschema/schema.json",
        "peartube_wire.rs",
        &hyperschema::Options::new(),
    )
    .expect("compile PearTube wire schema");
    hyperschema::build(
        "spec/ipc-schema/schema.json",
        "peartube_ipc_schema.rs",
        &hyperschema::Options::new(),
    )
    .expect("compile PearTube IPC schema");
    hrpc::build(
        "spec/ipc-hrpc/hrpc.json",
        "peartube_ipc_hrpc.rs",
        "super::ipc_schema",
    )
    .expect("compile PearTube IPC HRPC");
}
