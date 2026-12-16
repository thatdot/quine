package com.thatdot.apidocs.readonly

import io.circe.Json
import io.circe.parser.parse

/** An OpenAPI document for tests. */
object ExampleSpec {

  /** Given the text of a JSON value, returns the value. */
  def j(s: String): Json = parse(s).fold(e => throw new IllegalArgumentException(s"bad json: $e"), identity)

  // A trimmed copy of the ingest-creation operation from the V2 OpenAPI document.
  val spec: ApiSpec = ApiSpec.fromJson(j("""
    {
      "openapi": "3.1.0",
      "info": {"title": "Example API", "version": "1.0"},
      "tags": [{"name": "Ingest Streams"}],
      "paths": {
        "/api/v2/graph/main/ingests": {
          "post": {
            "tags": ["Ingest Streams"],
            "summary": "Create Ingest Stream",
            "requestBody": {
              "required": true,
              "content": {
                "application/yaml": {"schema": {"$ref": "#/components/schemas/Ingest"}},
                "application/json": {
                  "schema": {"$ref": "#/components/schemas/Ingest"},
                  "example": {"name": "numbers", "source": {"type": "NumberIterator", "startOffset": 0}, "query": "RETURN 1"}
                }
              }
            },
            "responses": {"201": {"description": "Created."}}
          }
        },
        "/api/v2/graph/main/ingests/{ingestName}": {
          "get": {
            "tags": ["Ingest Streams"],
            "parameters": [{"name": "ingestName", "in": "path", "required": true, "schema": {"type": "string"}}],
            "responses": {"200": {"description": "OK"}}
          }
        }
      },
      "components": {
        "schemas": {
          "Ingest": {
            "type": "object",
            "required": ["name", "source", "query"],
            "properties": {
              "name": {"type": "string"},
              "source": {"$ref": "#/components/schemas/IngestSource"},
              "query": {"type": "string"},
              "parallelism": {"type": "integer", "default": 16},
              "tags": {"type": "array", "items": {"type": "string"}},
              "decoders": {"type": "array", "items": {"type": "string", "enum": ["GZIP", "BASE64"]}},
              "properties": {"type": "object", "additionalProperties": {"type": "string"}},
              "onRecordError": {"$ref": "#/components/schemas/OnRecordError"}
            }
          },
          "IngestSource": {
            "oneOf": [{"$ref": "#/components/schemas/File"}, {"$ref": "#/components/schemas/NumberIterator"}],
            "discriminator": {
              "propertyName": "type",
              "mapping": {"File": "#/components/schemas/File", "NumberIterator": "#/components/schemas/NumberIterator"}
            }
          },
          "File": {
            "title": "File Ingest",
            "type": "object",
            "required": ["format", "path", "type"],
            "properties": {
              "format": {"$ref": "#/components/schemas/FileFormat"},
              "path": {"type": "string"},
              "type": {"type": "string", "const": "File"}
            }
          },
          "NumberIterator": {
            "title": "Number Iterator Ingest",
            "type": "object",
            "required": ["type"],
            "properties": {"startOffset": {"type": "integer", "default": 0}, "type": {"type": "string", "const": "NumberIterator"}}
          },
          "FileFormat": {
            "oneOf": [{"$ref": "#/components/schemas/Line"}, {"$ref": "#/components/schemas/CSV"}],
            "discriminator": {"propertyName": "type"}
          },
          "Line": {"type": "object", "required": ["type"], "properties": {"type": {"type": "string", "const": "Line"}}},
          "CSV": {
            "type": "object",
            "required": ["type", "delimiter"],
            "properties": {"type": {"type": "string", "const": "CSV"}, "delimiter": {"type": "string", "enum": [",", ";"]}}
          },
          "OnRecordError": {
            "type": "object",
            "properties": {"logRecord": {"type": "boolean", "default": true}, "retries": {"type": "integer"}}
          }
        }
      }
    }
  """))

  val createIngest: Operation = spec.operations.find(_.method == "POST").get
  val ingestSchema: Json = j("""{"$ref": "#/components/schemas/Ingest"}""")
  val sourceVariants: JsonSchemas.Variants = variantsOf("IngestSource")
  val formatVariants: JsonSchemas.Variants = variantsOf("FileFormat")

  /** Given the name of a `oneOf` schema, returns its alternatives. */
  def variantsOf(schemaName: String): JsonSchemas.Variants =
    JsonSchemas
      .variants(spec.root, JsonSchemas.resolve(spec.root, j(s"""{"$$ref": "#/components/schemas/$schemaName"}""")))
      .get
}
