A javapeppers workflow is an XML dataflow config. Its elements:

- `dataflow`: the root; holds one or more `connector` elements, which run in parallel, so they must not depend on each other
- `connector`: one of `source`, `aggregator` or `concentrator`, then optionally `observers` and `process`, then one or more `destination` elements
- `source`: a `reader` and a `parser` (`aggregator` holds several `source` elements, `concentrator` holds one)
- `observers`: `observer` elements
- `process`: `filter`, `transform`, `monitor` and `action` steps, which each record passes through in order
- `destination`: a `builder` and a `writer`; the destination itself has no class

Every element that takes a component names it in `class`, with the full class name, and gives its settings as attributes.
Some components also take a `record` element holding `field` elements (`name`, and `iskey` for a key).

Never write a password or other secret in a workflow. Use a reference, filled in where the workflow runs:
`${env:NAME}`, `${file:/path}` or `${sysprop:name}`, with an optional default as in `${env:PORT:-8080}`.
