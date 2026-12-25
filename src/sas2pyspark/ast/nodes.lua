-- MIT License
--
-- Copyright (c) 2026 Abhishek Ulayil
--
-- Permission is hereby granted, free of charge, to any person obtaining a copy
-- of this software and associated documentation files (the "Software"), to deal
-- in the Software without restriction, including without limitation the rights
-- to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
-- copies of the Software, and to permit persons to whom the Software is
-- furnished to do so, subject to the following conditions:
--
-- The above copyright notice and this permission notice shall be included in all
-- copies or substantial portions of the Software.
--
-- THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
-- IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
-- FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
-- AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
-- LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
-- OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
-- SOFTWARE.

--- Canonical, SQL-neutral SAS syntax tree.
--
-- All node tables have { tag = <registered tag>, span = <Span> }.
-- Span offsets are 1-based, half-open [start_offset, end_offset); end_line/
-- end_col identify the exclusive end position. A zero-width span is valid.
-- The parser, not this module, owns source text and tokenization.
--
-- Identifier = { key = lowercase decoded name, raw = source spelling,
--                quoted = boolean, span = optional Span, name = decoded name }
-- Name literals such as 'Gross Premium'n retain their original `raw`.
-- `name` is optional for ordinary identifiers but is computed for name literals.
-- `key` is case-folded with Lua string.lower (ASCII-oriented); full SAS
-- encoding-specific case folding can be supplied by the lexer via `key`.
--
-- Child-field schemas are exported as N.schema. A child declared `one` is a
-- node; `many` is a dense array of nodes. Other fields (names, spans, options,
-- punctuation and raw snippets) are metadata and never visited as children.
-- No semantic annotations are stored on nodes: use external side tables.
--
-- Every schema below documents the fields of its node shape. In addition to
-- `tag` and `span`, `required` lists mandatory fields. Optional non-child
-- fields are in `optional`; `children` declares AST edges. `extra` fields
-- are permitted to retain future lossless parser metadata. No SQL fields.

local N = {}
local schema = {}
N.schema = schema

local function copy(t)
  local out = {}
  for k, v in pairs(t) do out[k] = v end
  return out
end

local function fail(message, depth)
  error("sas2pyspark.ast.nodes: " .. message, (depth or 1) + 1)
end

--- Construct and validate an exact source span. Also accepts a Span table.
function N.span(start_offset, end_offset, start_line, start_col, end_line, end_col)
  local s = type(start_offset) == "table" and copy(start_offset) or {
    start_offset = start_offset, end_offset = end_offset,
    start_line = start_line, start_col = start_col,
    end_line = end_line, end_col = end_col,
  }
  local ok, msg = N.assert_span_shape(s)
  if not ok then fail(msg, 2) end
  return s
end

function N.assert_span_shape(s)
  if type(s) ~= "table" then return false, "span must be a table" end
  for _, k in ipairs({"start_offset", "end_offset", "start_line", "start_col", "end_line", "end_col"}) do
    if type(s[k]) ~= "number" or s[k] % 1 ~= 0 or s[k] < 1 then
      return false, "span." .. k .. " must be a positive integer"
    end
  end
  if s.end_offset < s.start_offset then return false, "span offsets reversed" end
  if s.end_line < s.start_line or
      (s.end_line == s.start_line and s.end_col < s.start_col) then
    return false, "span line/columns reversed"
  end
  return true
end

local function decode_identifier(raw)
  local quote = raw:sub(1, 1)
  if (quote == "'" or quote == '"') and raw:sub(-1):lower() == "n" and
      raw:sub(-2, -2) == quote then
    local inside = raw:sub(2, -3)
    return (inside:gsub(quote .. quote, quote)), true
  end
  return raw, false
end

--- Accepts raw spelling plus optional span, or a fields table.
function N.identifier(raw, span, key)
  local fields = type(raw) == "table" and copy(raw) or {raw = raw, span = span, key = key}
  if type(fields.raw) ~= "string" or fields.raw == "" then
    fail("identifier.raw must be a nonempty string", 2)
  end
  local decoded, quoted = decode_identifier(fields.raw)
  if fields.name == nil then fields.name = decoded end
  if fields.quoted == nil then fields.quoted = quoted end
  if fields.key == nil then fields.key = fields.name:lower() end
  if type(fields.name) ~= "string" or type(fields.key) ~= "string" or
      fields.key == "" or type(fields.quoted) ~= "boolean" then
    fail("identifier requires name/key strings and a quoted boolean", 2)
  end
  if fields.span ~= nil then
    local ok, msg = N.assert_span_shape(fields.span)
    if not ok then fail("identifier " .. msg, 2) end
  end
  return fields
end

local function define(tag, required, children, optional)
  schema[tag] = { required = required or {}, children = children or {}, optional = optional or {} }
end

-- Top-level syntax and DATA steps.
define("Program", {"units"}, {units = "many"})
define("DataStep", {"statements"}, {statements = "many", outputs = "many"}, {"outputs", "options", "data_token_span", "run_span"})
define("ProcStep", {"kind", "statements"}, {options = "many", statements = "many"}, {"name", "proc_span", "run_span"})
define("Unsupported", {"kind", "raw"}, {}, {"reason", "diagnostic_code"})
define("EmptyStatement", {}, {}, {"semicolon_span"})

-- DATA step statements; syntax distinctions are deliberate.
define("Assignment", {"target", "value"}, {target = "one", subscript = "one", extra_indices = "many", value = "one"}, {"equals_span"})
define("SumStatement", {"target", "value"}, {target = "one", value = "one"}, {"plus_span"})
define("IfStatement", {"condition", "then_body"}, {condition = "one", then_body = "one", else_body = "one"}, {"if_span", "then_span", "else_span"})
define("SubsettingIf", {"condition"}, {condition = "one"}, {"if_span"})
define("DoBlock", {"statements"}, {statements = "many", iterator = "one", from = "one", to = "one", by = "one", condition = "one"}, {"mode", "while_until", "do_span", "end_span"})
define("CountedDo", {"index", "start", "stop", "statements"}, {start = "one", stop = "one", increment = "one", condition = "one", statements = "many"}, {"test"})
define("ConditionalDo", {"test", "condition", "statements"}, {condition = "one", statements = "many"})
define("Continue")
define("Leave")
define("SelectGroup", {"clauses"}, {selector="one",clauses="many",otherwise="one"})
define("WhenClause", {"conditions", "action"}, {conditions="many",action="one"})
define("WhereStatement", {"condition"}, {condition = "one"}, {"where_span"})
define("SetStatement", {"sources"}, {sources = "many"}, {"options", "set_span"})
define("MergeStatement", {"sources"}, {sources = "many"}, {"options", "merge_span"})
define("ByStatement", {"variables"}, {variables = "many"}, {"notsorted", "by_span"})
define("OutputStatement", {}, {targets = "many"}, {"output_span"})
define("DeleteStatement", {}, {}, {"delete_span"})
define("StopStatement", {}, {}, {"stop_span"})
define("RetainStatement", {"items"}, {items = "many"}, {"retain_span"})
define("KeepStatement", {"variables"}, {variables = "many"})
define("DropStatement", {"variables"}, {variables = "many"})
define("RenameStatement", {"pairs"}, {pairs = "many"})
define("RenamePair", {"old", "new"}, {old = "one", new = "one"})
define("LengthStatement", {"items"}, {items = "many"})
define("LengthSpec", {"target", "length"}, {target = "one", length = "one"}, {"character", "dollar_span"})
define("FormatStatement", {"items"}, {items = "many"})
define("InformatStatement", {"items"}, {items = "many"})
define("FormatSpec", {"variables", "format"}, {variables = "many"}, {"format_span"})
define("InformatSpec", {"variables", "informat"}, {variables = "many"}, {"informat_span"})
define("ArrayStatement", {"name", "elements"}, {elements = "many", dimensions = "many", initial_values = "many"}, {"options"})
define("DatasetRef", {"name"}, {}, {"library", "options", "alias"})
define("VariableList", {"items"}, {items = "many"}, {"list_kind"})

-- PROC-specific syntax (still SAS AST, not relational IR).
define("ProcOption", {"name"}, {value = "one"}, {"equals_span"})
define("ProcSort", {"statements"}, {statements = "many"}, {"options"})
define("ProcSql", {"statements"}, {statements = "many"}, {"options"})
define("SqlSelect", {"columns"}, {columns = "many", from = "many", where = "one", group_by = "many", having = "one", order_by = "many"}, {"distinct", "options"})
define("SqlSelectItem", {"expression"}, {expression = "one"}, {"alias"})
define("SqlTableRef", {"source"}, {source = "one", condition = "one"}, {"alias", "join_kind"})
define("SqlOrderItem", {"expression"}, {expression = "one"}, {"descending"})
define("SqlCreateTable", {"target", "query"}, {target = "one", query = "one"}, {"options"})
define("SqlInsert", {"target"}, {target = "one", query = "one", values = "many"}, {"columns"})
define("SqlUpdate", {"target", "assignments"}, {target = "one", assignments = "many", where = "one"})
define("SqlDelete", {"target"}, {target = "one", where = "one"})
define("SqlUnion", {"left", "right"}, {left = "one", right = "one"}, {"all"})

-- Expressions; values are surface syntax, not interpreted SQL values.
define("Literal", {"kind", "raw"}, {}, {"value", "missing_code", "quote_style"})
define("VariableRef", {"name"}, {}, {"qualifier", "name_span"})
define("FirstLastRef", {"which", "name"}, {}, {"prefix_span", "name_span"})
define("BinaryExpr", {"operator", "left", "right"}, {left = "one", right = "one"}, {"operator_span"})
define("UnaryExpr", {"operator", "operand"}, {operand = "one"}, {"operator_span"})
define("FunctionCall", {"name", "arguments"}, {arguments = "many"}, {"name_span", "open_paren_span", "close_paren_span"})
define("CallArgument", {"value"}, {value = "one"}, {"name"})
define("ParenthesizedExpr", {"expression"}, {expression = "one"})
define("ArrayRef", {"array", "indices"}, {array = "one", indices = "many"})
define("OfList", {"name", "selector"})
define("HashDeclaration", {"object","dataset"})
define("HashDefinition", {"object","method","fields"})
define("HashCall", {"object","method","keys"})
define("HashStatement", {"call"}, {call="one"})
define("DescriptorSet", {"dataset"}, {dataset="one"})
define("CaseExpr", {"branches"}, {base = "one", branches = "many", else_value = "one"})
define("CaseBranch", {"when", "value"}, {when = "one", value = "one"})
define("BetweenExpr", {"value", "lower", "upper"}, {value = "one", lower = "one", upper = "one"}, {"negated"})
define("InExpr", {"value", "items"}, {value = "one", items = "many"}, {"negated"})
define("IsMissingExpr", {"value"}, {value = "one"}, {"negated"})

-- Syntax nodes produced by the PROC SQL and procedure parsers. Identifier
-- records, option token lists and unparsed attribute values are metadata.
define("CreateTableAs", {"name","query"}, {name="one",query="one"})
define("SelectStatement", {"items"}, {items="many",from="many",joins="many",
  where="one",group_by="many",having="one",order_by="many"})
define("SelectItem", {"expression"}, {expression="one"})
define("TableReference", {"name"}, {name="one",dataset_options="many"})
define("OrderItem", {}, {expression="one"})
define("JoinClause", {}, {table="one",on="one"})
define("SetQuery", {}, {first="one",unions="many"})
define("UnionArm", {}, {query="one"})
define("SubqueryTable", {}, {query="one"})
define("ScalarSubquery", {}, {query="one"})
define("ExistsExpression", {}, {query="one"})
define("CaseExpression", {}, {base="one",branches="many",otherwise="one"})
define("SqlCaseBranch", {}, {condition="one",value="one"})
define("UnaryExpression", {}, {rhs="one"})
define("BinaryExpression", {}, {lhs="one",rhs="one"})
define("CallExpression", {}, {args="many"})
define("IsNullExpression", {}, {value="one"})
define("BetweenExpression", {}, {value="one",low="one",high="one"})
define("InExpression", {}, {value="one",values="many",subquery="one"})
define("InRange", {"low","high"}, {low="one",high="one"})
define("LikeExpression", {}, {value="one",pattern="one",escape="one"})
define("ContainsExpression", {}, {value="one",pattern="one"})
define("ProcStatement", {}, {items="many",requests="many",options="many"})
define("ParsedProcOption", {}, {value_tokens="many",dataset="one"})
define("RawDataStatement", {}, {region="one"})
define("InputStatement")
define("InlineInfileStatement")
define("ParsedByStatement", {"variables"}, {})
for _,tag in ipairs({"QualifiedName","ColumnReference","Star","NumericLiteral",
  "StringLiteral","SasMissingLiteral","SasTypedLiteral","NullLiteral",
  "CalculatedReference","Identifier","ByItem","ByModifier","TableRequest",
  "AttributeStatement","CommentStatement","RawDataRegion","CallStatement",
  "DatasetOption","UnsupportedSqlStatement","UnsupportedProcStatement",
  "UnsupportedStatement","UnsupportedProcStep","UnsupportedProcOption"}) do
  define(tag, {}, {})
end

--- Explicit, guarded schema extension for additional parser tags.
-- Registration must happen at initialization, not during traversal.
function N.register(tag, spec)
  if type(tag) ~= "string" or tag == "" or schema[tag] then
    fail("invalid or duplicate node tag " .. tostring(tag), 2)
  end
  if type(spec) ~= "table" or type(spec.children) ~= "table" or type(spec.required) ~= "table" then
    fail("schema requires required and children tables", 2)
  end
  for field, mode in pairs(spec.children) do
    if type(field) ~= "string" or (mode ~= "one" and mode ~= "many") then
      fail("schema child fields must be named one/many", 2)
    end
  end
  schema[tag] = {required = copy(spec.required), children = copy(spec.children), optional = copy(spec.optional or {})}
end

function N.child_fields(tag)
  local spec = schema[tag]
  if not spec then return nil end
  local fields = {}
  for k in pairs(spec.children) do fields[#fields + 1] = k end
  table.sort(fields)
  return fields
end

function N.is_node(x)
  return type(x) == "table" and type(x.tag) == "string" and schema[x.tag] ~= nil
end

local function check_identifier(id)
  if type(id) ~= "table" or type(id.raw) ~= "string" or
      type(id.key) ~= "string" or type(id.quoted) ~= "boolean" then
    return false, "expected Identifier {raw, key, quoted}"
  end
  if id.span ~= nil then return N.assert_span_shape(id.span) end
  return true
end

local identifier_fields = {
  DatasetRef = {"name", "library", "alias"}, VariableRef = {"name", "qualifier"},
  CountedDo = {"index"},
  FirstLastRef = {"name"}, FunctionCall = {"name"}, ProcOption = {"name"},
  ProcStep = {"name"}, ArrayStatement = {"name"}, SqlSelectItem = {"alias"},
  SqlTableRef = {"alias"}, CallArgument = {"name"},
}

--- Validate one node and its descendants. Returns (boolean, message).
-- Cycle detection avoids runaway recursion on malformed manually built trees.
function N.assert_node_shape(root)
  local active = {}
  local function check(node, path)
    if not N.is_node(node) then return false, path .. ": unknown or absent tag" end
    if active[node] then return false, path .. ": cyclic child relationship" end
    local ok, msg = N.assert_span_shape(node.span)
    if not ok then return false, path .. ": " .. msg end
    local spec = schema[node.tag]
    for _, field in ipairs(spec.required) do
      if node[field] == nil then return false, path .. ": missing required " .. field end
    end
    for _, field in ipairs(identifier_fields[node.tag] or {}) do
      if node[field] ~= nil then
        ok, msg = check_identifier(node[field])
        if not ok then return false, path .. "." .. field .. ": " .. msg end
      end
    end
    if node.tag == "Literal" and (type(node.kind) ~= "string" or type(node.raw) ~= "string") then
      return false, path .. ": Literal kind/raw must be strings"
    end
    if node.tag == "Unsupported" and (type(node.kind) ~= "string" or type(node.raw) ~= "string") then
      return false, path .. ": Unsupported kind/raw must be strings"
    end
    if node.tag == "ProcStep" and type(node.kind) ~= "string" then
      return false, path .. ": ProcStep kind must be a string"
    end
    if node.tag == "BinaryExpr" or node.tag == "UnaryExpr" then
      if type(node.operator) ~= "string" then return false, path .. ": operator must be string" end
    end
    if node.tag == "FirstLastRef" and node.which ~= "FIRST" and node.which ~= "LAST" then
      return false, path .. ": which must be FIRST or LAST"
    end
    if node.tag == "CountedDo" and (node.test == nil) ~= (node.condition == nil) then
      return false, path .. ": counted DO requires both test and condition when either is present"
    end
    if (node.tag == "ConditionalDo" or node.tag == "CountedDo" and node.test ~= nil) and
        node.test ~= "while" and node.test ~= "until" then
      return false, path .. ": test must be while or until"
    end
    active[node] = true
    for _, field in ipairs(N.child_fields(node.tag)) do
      local mode, value = spec.children[field], node[field]
      if value ~= nil then
        if mode == "one" then
          ok, msg = check(value, path .. "." .. field)
          if not ok then active[node] = nil; return false, msg end
        elseif type(value) ~= "table" then
          active[node] = nil; return false, path .. "." .. field .. ": expected node array"
        else
          local count = 0
          for k in pairs(value) do
            count = count + 1
            if type(k) ~= "number" or k < 1 or k % 1 ~= 0 then
              active[node] = nil; return false, path .. "." .. field .. ": array must be dense"
            end
          end
          if count ~= #value then
            active[node] = nil; return false, path .. "." .. field .. ": array must be dense"
          end
          for i = 1, #value do
            ok, msg = check(value[i], path .. "." .. field .. "[" .. i .. "]")
            if not ok then active[node] = nil; return false, msg end
          end
        end
      end
    end
    active[node] = nil
    return true
  end
  return check(root, "AST")
end

-- Validation is opt-in for production and on by default for tests that set
-- N.set_debug(true). Explicit assert_node_shape is always fully recursive.
local debug_validation = false
function N.set_debug(enabled)
  debug_validation = not not enabled
end

local function make(tag, fields)
  if type(fields) ~= "table" then fail(tag .. " constructor requires fields table", 2) end
  local node = copy(fields)
  if node.tag ~= nil and node.tag ~= tag then fail("conflicting tag for " .. tag, 2) end
  node.tag = tag
  if debug_validation then
    local ok, msg = N.assert_node_shape(node)
    if not ok then fail(msg, 2) end
  end
  return node
end

function N.new(tag, fields)
  if not schema[tag] then fail("unregistered tag " .. tostring(tag), 2) end
  return make(tag, fields)
end

function N.program(fields) return make("Program", fields) end
function N.data_step(fields) return make("DataStep", fields) end
function N.proc_step(kind, fields)
  if type(kind) == "table" and fields == nil then
    fields, kind = kind, kind.kind
  end
  local f = copy(fields or {})
  f.kind = kind
  return make("ProcStep", f)
end
function N.assignment(fields) return make("Assignment", fields) end
function N.sum_statement(fields) return make("SumStatement", fields) end
function N.if_statement(fields) return make("IfStatement", fields) end
function N.do_block(fields) return make("DoBlock", fields) end
function N.literal(fields) return make("Literal", fields) end
function N.variable_ref(fields) return make("VariableRef", fields) end
function N.binary_expr(fields) return make("BinaryExpr", fields) end
function N.unary_expr(fields) return make("UnaryExpr", fields) end
function N.function_call(fields) return make("FunctionCall", fields) end
function N.unsupported(kind, fields)
  if type(kind) == "table" and fields == nil then
    fields, kind = kind, kind.kind
  end
  local f = copy(fields or {})
  f.kind = kind
  return make("Unsupported", f)
end

return N
