spark_locals_without_parens = [
  dictionary: 1,
  engine: 1,
  field: 2,
  field: 3,
  monotonic: 1,
  name: 1,
  order_by: 1,
  partition_by: 1,
  paused: 1,
  required: 1,
  retention: 1,
  server_set: 1,
  settings: 1,
  tenant_scope: 1,
  ttl: 1
]

[
  import_deps: [:ash, :spark],
  inputs: ["{mix,.formatter}.exs", "{config,lib,test}/**/*.{ex,exs}"],
  locals_without_parens: spark_locals_without_parens,
  export: [locals_without_parens: spark_locals_without_parens]
]
