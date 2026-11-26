#nullable enable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace Uroboros
{
    /// <summary>One validation / import problem. Path is a JSONPath-like pointer (e.g. $.params[0].sp_signal).</summary>
    public sealed record CbError(string Path, string Message);

    /// <summary>
    /// Minimal JSON Schema (draft 2020-12 subset) validator used by the connector-box registry.
    /// No external package: the plant machine builds offline.
    ///
    /// Supported keywords: type, enum, const, properties, required, additionalProperties (bool or schema),
    /// items, minItems, maxItems, minimum, maximum, exclusiveMinimum, exclusiveMaximum, minLength, maxLength,
    /// pattern, minProperties, $ref (local "#/..." only), $defs.
    /// Annotations ignored: $schema, $id, $comment, title, description, default, examples, format.
    /// Any other keyword makes the schema itself invalid (fail loud instead of silently not checking).
    /// </summary>
    public sealed class CbJsonSchema
    {
        private static readonly HashSet<string> Annotations = new(StringComparer.Ordinal)
        {
            "$schema", "$id", "$comment", "title", "description", "default", "examples", "format", "$defs"
        };

        private static readonly HashSet<string> Keywords = new(StringComparer.Ordinal)
        {
            "type", "enum", "const", "properties", "required", "additionalProperties", "items",
            "minItems", "maxItems", "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum",
            "minLength", "maxLength", "pattern", "minProperties", "$ref"
        };

        private readonly JsonElement _root;
        public string Name { get; }

        private CbJsonSchema(JsonElement root, string name)
        {
            _root = root;
            Name = name;
            var problems = new List<string>();
            CheckSchema(root, "#", problems);
            if (problems.Count > 0)
                throw new FormatException($"invalid schema '{name}': " + string.Join("; ", problems));
        }

        public static CbJsonSchema Parse(string json, string name = "inline")
        {
            using var doc = JsonDocument.Parse(json);
            return new CbJsonSchema(doc.RootElement.Clone(), name);
        }

        public static CbJsonSchema Load(string path)
            => Parse(File.ReadAllText(path), Path.GetFileName(path));

        public List<CbError> Validate(JsonElement instance, string basePath = "$")
        {
            var errors = new List<CbError>();
            Check(_root, instance, basePath, errors, 0);
            return errors;
        }

        // ------------------------------------------------------------ schema self-check

        private static void CheckSchema(JsonElement s, string at, List<string> problems)
        {
            if (s.ValueKind == JsonValueKind.True || s.ValueKind == JsonValueKind.False) return;
            if (s.ValueKind != JsonValueKind.Object) { problems.Add($"{at}: schema must be object or bool"); return; }

            foreach (var p in s.EnumerateObject())
            {
                if (!Keywords.Contains(p.Name) && !Annotations.Contains(p.Name))
                    problems.Add($"{at}: unsupported keyword '{p.Name}'");

                switch (p.Name)
                {
                    case "properties":
                    case "$defs":
                        if (p.Value.ValueKind != JsonValueKind.Object) { problems.Add($"{at}/{p.Name}: must be object"); break; }
                        foreach (var c in p.Value.EnumerateObject()) CheckSchema(c.Value, $"{at}/{p.Name}/{c.Name}", problems);
                        break;
                    case "additionalProperties":
                    case "items":
                        CheckSchema(p.Value, $"{at}/{p.Name}", problems);
                        break;
                    case "pattern":
                        try { _ = new Regex(p.Value.GetString() ?? "", RegexOptions.CultureInvariant); }
                        catch (ArgumentException ex) { problems.Add($"{at}/pattern: {ex.Message}"); }
                        break;
                    case "$ref":
                        var r = p.Value.GetString() ?? "";
                        if (!r.StartsWith("#", StringComparison.Ordinal)) problems.Add($"{at}/$ref: only local refs supported");
                        break;
                }
            }
        }

        // ------------------------------------------------------------ validation

        private void Check(JsonElement s, JsonElement v, string path, List<CbError> errors, int depth)
        {
            if (depth > 64) { errors.Add(new CbError(path, "schema recursion too deep")); return; }
            if (s.ValueKind == JsonValueKind.True) return;
            if (s.ValueKind == JsonValueKind.False) { errors.Add(new CbError(path, "value not allowed")); return; }

            if (s.TryGetProperty("$ref", out var refEl))
            {
                var target = Resolve(refEl.GetString() ?? "");
                if (target is null) { errors.Add(new CbError(path, $"schema $ref not found: {refEl.GetString()}")); return; }
                Check(target.Value, v, path, errors, depth + 1);
            }

            if (s.TryGetProperty("type", out var typeEl) && !TypeMatches(typeEl, v))
            {
                errors.Add(new CbError(path, $"expected type {TypeText(typeEl)}, got {KindText(v)}"));
                return; // other keywords make no sense on the wrong type
            }

            if (s.TryGetProperty("const", out var constEl) && !JsonElement.DeepEquals(constEl, v))
                errors.Add(new CbError(path, $"must equal {constEl.GetRawText()}"));

            if (s.TryGetProperty("enum", out var enumEl) && enumEl.ValueKind == JsonValueKind.Array
                && !enumEl.EnumerateArray().Any(e => JsonElement.DeepEquals(e, v)))
            {
                var allowed = string.Join(", ", enumEl.EnumerateArray().Select(e => e.GetRawText()));
                errors.Add(new CbError(path, $"value {Short(v)} not in enum [{allowed}]"));
            }

            switch (v.ValueKind)
            {
                case JsonValueKind.Object: CheckObject(s, v, path, errors, depth); break;
                case JsonValueKind.Array: CheckArray(s, v, path, errors, depth); break;
                case JsonValueKind.String: CheckString(s, v, path, errors); break;
                case JsonValueKind.Number: CheckNumber(s, v, path, errors); break;
            }
        }

        private void CheckObject(JsonElement s, JsonElement v, string path, List<CbError> errors, int depth)
        {
            if (s.TryGetProperty("required", out var req) && req.ValueKind == JsonValueKind.Array)
                foreach (var r in req.EnumerateArray())
                {
                    var name = r.GetString() ?? "";
                    if (!v.TryGetProperty(name, out _))
                        errors.Add(new CbError(Child(path, name), "required property missing"));
                }

            if (s.TryGetProperty("minProperties", out var minP) && v.EnumerateObject().Count() < minP.GetInt32())
                errors.Add(new CbError(path, $"must have at least {minP.GetInt32()} properties"));

            s.TryGetProperty("properties", out var props);
            var hasProps = props.ValueKind == JsonValueKind.Object;
            s.TryGetProperty("additionalProperties", out var addl);

            foreach (var p in v.EnumerateObject())
            {
                var childPath = Child(path, p.Name);
                if (hasProps && props.TryGetProperty(p.Name, out var ps))
                    Check(ps, p.Value, childPath, errors, depth + 1);
                else if (addl.ValueKind == JsonValueKind.False)
                    errors.Add(new CbError(childPath, "unknown property"));
                else if (addl.ValueKind == JsonValueKind.Object)
                    Check(addl, p.Value, childPath, errors, depth + 1);
            }
        }

        private void CheckArray(JsonElement s, JsonElement v, string path, List<CbError> errors, int depth)
        {
            var n = v.GetArrayLength();
            if (s.TryGetProperty("minItems", out var mi) && n < mi.GetInt32())
                errors.Add(new CbError(path, $"must have at least {mi.GetInt32()} items"));
            if (s.TryGetProperty("maxItems", out var ma) && n > ma.GetInt32())
                errors.Add(new CbError(path, $"must have at most {ma.GetInt32()} items"));
            if (s.TryGetProperty("items", out var items))
            {
                var i = 0;
                foreach (var e in v.EnumerateArray())
                    Check(items, e, path + "[" + (i++).ToString(CultureInfo.InvariantCulture) + "]", errors, depth + 1);
            }
        }

        private static void CheckString(JsonElement s, JsonElement v, string path, List<CbError> errors)
        {
            var str = v.GetString() ?? "";
            var len = new StringInfo(str).LengthInTextElements;
            if (s.TryGetProperty("minLength", out var mn) && len < mn.GetInt32())
                errors.Add(new CbError(path, $"length must be >= {mn.GetInt32()}"));
            if (s.TryGetProperty("maxLength", out var mx) && len > mx.GetInt32())
                errors.Add(new CbError(path, $"length must be <= {mx.GetInt32()}"));
            if (s.TryGetProperty("pattern", out var pat))
            {
                var re = pat.GetString() ?? "";
                if (!Regex.IsMatch(str, re, RegexOptions.CultureInvariant, TimeSpan.FromMilliseconds(200)))
                    errors.Add(new CbError(path, $"'{str}' does not match pattern {re}"));
            }
        }

        private static void CheckNumber(JsonElement s, JsonElement v, string path, List<CbError> errors)
        {
            var d = v.GetDouble();
            string F(JsonElement e) => e.GetDouble().ToString("R", CultureInfo.InvariantCulture);
            if (s.TryGetProperty("minimum", out var a) && d < a.GetDouble()) errors.Add(new CbError(path, $"must be >= {F(a)}"));
            if (s.TryGetProperty("maximum", out var b) && d > b.GetDouble()) errors.Add(new CbError(path, $"must be <= {F(b)}"));
            if (s.TryGetProperty("exclusiveMinimum", out var c) && d <= c.GetDouble()) errors.Add(new CbError(path, $"must be > {F(c)}"));
            if (s.TryGetProperty("exclusiveMaximum", out var e2) && d >= e2.GetDouble()) errors.Add(new CbError(path, $"must be < {F(e2)}"));
        }

        private JsonElement? Resolve(string reference)
        {
            if (reference == "#") return _root;
            if (!reference.StartsWith("#/", StringComparison.Ordinal)) return null;
            var cur = _root;
            foreach (var raw in reference.Substring(2).Split('/'))
            {
                var seg = raw.Replace("~1", "/").Replace("~0", "~");
                if (cur.ValueKind != JsonValueKind.Object || !cur.TryGetProperty(seg, out cur)) return null;
            }
            return cur;
        }

        private static bool TypeMatches(JsonElement typeEl, JsonElement v)
        {
            if (typeEl.ValueKind == JsonValueKind.Array)
                return typeEl.EnumerateArray().Any(t => One(t.GetString() ?? "", v));
            return One(typeEl.GetString() ?? "", v);

            static bool One(string t, JsonElement v) => t switch
            {
                "object" => v.ValueKind == JsonValueKind.Object,
                "array" => v.ValueKind == JsonValueKind.Array,
                "string" => v.ValueKind == JsonValueKind.String,
                "boolean" => v.ValueKind is JsonValueKind.True or JsonValueKind.False,
                "null" => v.ValueKind == JsonValueKind.Null,
                "number" => v.ValueKind == JsonValueKind.Number,
                "integer" => v.ValueKind == JsonValueKind.Number
                             && (v.TryGetInt64(out _) || Math.Floor(v.GetDouble()) == v.GetDouble()),
                _ => false
            };
        }

        private static string TypeText(JsonElement t)
            => t.ValueKind == JsonValueKind.Array ? string.Join("|", t.EnumerateArray().Select(x => x.GetString())) : t.GetString() ?? "?";

        private static string KindText(JsonElement v) => v.ValueKind switch
        {
            JsonValueKind.True or JsonValueKind.False => "boolean",
            _ => v.ValueKind.ToString().ToLowerInvariant()
        };

        private static string Short(JsonElement v)
        {
            var t = v.GetRawText();
            return t.Length > 60 ? t.Substring(0, 57) + "..." : t;
        }

        private static readonly Regex SimpleName = new("^[A-Za-z_][A-Za-z0-9_]*$", RegexOptions.CultureInvariant);

        public static string Child(string path, string name)
            => SimpleName.IsMatch(name) ? path + "." + name : path + "['" + name.Replace("'", "\\'") + "']";

        public static string Index(string path, int i) => path + "[" + i.ToString(CultureInfo.InvariantCulture) + "]";
    }
}
