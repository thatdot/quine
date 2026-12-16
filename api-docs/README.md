# api-docs

A user-friendly interface for reading and running the endpoints described in an OpenAPI specification.

This implements Quine's interactive docs page and the non-interactive (read-only) [API docs on the website](https://quine.io/reference/rest-api). This is an alternative to other OpenAPI viewers like [Stoplight](https://docs.stoplight.io) (which this implementation replaces) and [Swagger](https://swagger.io).

This project is separable from Quine; it does not talk about or reference Quine in any way and does not depend on other sbt projects in this monorepo.

One limitation is that only basic Markdown syntax is supported (see `Markdown.scala`).

## Why not Stoplight?

Replacing Stoplight removed 265 transitive npm packages, or 288 if we count different versions of the same package separately. Some of these dependencies were large (e.g., `@stoplight/mosaic` at 8.3 MB), were prone to CVEs (e.g., `js-cookie`), or both (e.g., the React packages at 12.5 MB, `@faker-js/faker` at 8.7 MB). Another 51 packages switched from being production to build-only dependencies (most of them being webpack dependencies). The size of the webpack bundle for the Quine OSS UI dropped from about 17.3 MB to 14.6 MB (a 16% reduction).

## Adding the Read-only Docs to a Website

The read-only docs can be built via

```shell
sbt api-docs/fullLinkJS
# ~> public/api-docs/target/scala-2.13/api-docs-opt/main.js
```

You can then include them in a website similar to the minimal example below. The `main.js` script searches for an element with `id="api-docs"` and puts the docs there. The `data-openapi-spec-url` tells the script which URL to download the OpenAPI specification from. You also need to include the stylesheet which is at `public/api-docs/src/main/resources/api-docs.css`.

```html
<html>
  <head>
    <link rel="stylesheet" href="api-docs.css" />
  </head>
  <body>
    <div id="api-docs" data-openapi-spec-url="..."></div>
    <script src="main.js"></script>
  </body>
</html>
```

## Code Tour

Scala applications can include these docs by calling one of two functions:

- `com.thatdot.apidocs.readonly.ReadOnlyDocs.apply` — Builds the docs page for _viewing_ an OpenAPI spec only.
- `com.thatdot.apidocs.interactive.InteractiveDocs.apply` — Builds the _interactive_ docs page. This includes additional features for constructing and running API requests.

_Some_ effort is made to keep the compiled read-only docs page small:

- It has zero NPM dependencies (e.g., no CoreUI).
- It does not depend on the interactive docs (i.e., nothing in `apidocs.readonly` depends on anyting in `apidocs.interactive`).
- It avoids using Scala's `Future` and `Set` because cutting them proved disproportionately beneficial.