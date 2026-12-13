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

--- DATA-step compile-time PDV construction and output projection.
--- @module sas2pyspark.semantic.variables
---
--- Contract (normalized AST; parser adapters can normalize aliases):
--- step.statements = { statement, ... } in source order.
--- SET/MERGE: {kind='set'|'merge', sources={{name/ref, schema?,
---   options={keep?,drop?,rename?,in_var?}}, ...}, end_var?}.
--- Declarations: {kind='length'|'attrib'|'format'|'informat',
---   declarations={{name, type?,length?,format?,informat?}, ...}}.
--- Assignments: {kind='assign'|'assignment'|'sum', target, expr}.
--- Output controls: {kind='keep'|'drop',vars={...}},
---   {kind='rename',map={old=new}}, BY/RETAIN with vars={...}.
--- output_datasets = {{name/ref, options}, ...}; output_options optional.
--- Expressions conform to sas2pyspark.semantic.types.infer_expr.
--- No SQL surface rules, runtime row values, or guessed observation order here.
local S = require('sas2pyspark.semantic.symbols')
local T = require('sas2pyspark.semantic.types')
local V = {}

local function copy(t)
  local out = {}
  for k,v in pairs(t or {}) do out[k] = v end
  return out
end
local function append(dst, source)
  for _,v in ipairs(source or {}) do dst[#dst+1] = v end
end
local function diag(ds, code, severity, message, span, notes, hints)
  local d = {code=code, severity=severity, message=message, span=span,
    notes=notes or {}, hints=hints or {}}
  ds[#ds+1] = d
  return d
end
local function name(x)
  if type(x) == 'table' then
    return x.identifier or x.name or x.raw or x.key or x.value
  end
  return x
end
local function ident(x)
  x = name(x)
  if type(x) ~= 'string' and type(x) ~= 'table' then return nil end
  local ok, id = pcall(S.identifier, x)
  if ok then return id end
  return nil
end
local function key(x)
  local i = ident(x)
  return i and i.key or nil
end
local function spelling(x)
  local i = ident(x)
  return i and (i.value or i.raw) or nil
end
local function list(xs)
  if xs == nil then return {} end
  if type(xs) ~= 'table' or xs.raw or xs.key or xs.name then return {xs} end
  return xs
end
local function list_set(xs)
  if xs == nil then return nil end
  local out = {}
  for _, x in ipairs(list(xs)) do
    local k = key(x)
    if k then out[k] = true end
  end
  return out
end
local function type_kind(t)
  if type(t) == 'table' then return t.kind or t.storage or 'unknown' end
  if type(t) ~= 'string' then return 'unknown' end
  t = t:lower()
  if t == '$' or t == 'char' or t == 'string' then return 'character' end
  if t == 'num' or t == 'number' then return 'numeric' end
  if t == 'bool' or t == 'boolean' then return 'booleanish' end
  return t
end
local function storage(t)
  local k = type_kind(t)
  if k == 'character' then return 'character' end
  if k == 'unknown' then return 'unknown' end
  return 'numeric'
end
local TYPES = {numeric=T.NUMERIC, character=T.CHARACTER, date=T.DATE,
  time=T.TIME, datetime=T.DATETIME, booleanish=T.BOOLEANISH, unknown=T.UNKNOWN}
local function canonical_type(value, length)
  if value == nil then return T.UNKNOWN end
  local k = type_kind(value)
  if k == 'character' then
    local l = length or (type(value) == 'table' and value.length)
    return T.character(l)
  end
  return TYPES[k] or T.UNKNOWN
end
local function size_of(t, length)
  if length ~= nil then return length end
  if T.is_character(t) then return t.length end
  if T.is_numeric(t) then return 8 end
  return nil
end
local function type_for(t, length)
  if T.is_character(t) then return T.character(length) end
  return t or T.UNKNOWN
end
local function attribute_source(origin, span, value)
  return {origin=origin, span=span, value=value}
end
local function has_errors(ds)
  for _,d in ipairs(ds) do if d.severity == 'error' then return true end end
  return false
end
local function source_ref(src)
  if type(src) == 'string' then return src end
  return src.ref or src.dataset or src.name or src.raw or src.member
end
local function rename_pairs(rename)
  local result = {}
  if type(rename) ~= 'table' then return result end
  if #rename > 0 then
    for _,p in ipairs(rename) do
      local old = p.old or p.from or p[1]
      local new = p.new or p.to or p[2]
      local k, n = key(old), spelling(new)
      if k and n then result[k] = n end
    end
  else
    for old,new in pairs(rename) do
      local k, n = key(old), spelling(new)
      if k and n then result[k] = n end
    end
  end
  return result
end
local function schema_columns(schema)
  if type(schema) ~= 'table' or schema.state == 'unknown' or schema.unknown then return nil end
  return schema.variables or schema.columns or schema
end

--- Apply INPUT dataset options to a known schema. Input KEEP/DROP inspect
--- original names; input RENAME changes names before the PDV sees them.
--- Unknown schemas remain unknown, with deferred option constraints.
--- @param schema table|nil
--- @param options table|nil
--- @return table transformed_schema, table diagnostics
function V.apply_dataset_options(schema, options)
  options = options or {}
  local ds, result = {}, {state='known', columns={}, variables={}}
  local cols = schema_columns(schema)
  if not cols then
    result.state, result.unknown = 'unknown', true
    result.deferred_constraints = {{kind='dataset_options',options=copy(options),span=options.span}}
    diag(ds,'SEM-201','warning','Input schema unknown; options cannot yet be resolved',options.span)
    return result, ds
  end
  local keep, drop = list_set(options.keep), list_set(options.drop)
  local renames = rename_pairs(options.rename)
  if keep and drop then
    diag(ds,'SEM-202','error','KEEP= and DROP= cannot both be used on one dataset',options.span)
  end
  local all, seen = {}, {}
  for _,field in ipairs(cols) do
    local old = field.identifier or field.name or field.raw or field
    local k, original = key(old), spelling(old)
    if not k then
      diag(ds,'SEM-INVALID-SCHEMA','error','Schema contains an unnamed variable',field.span or options.span)
    elseif all[k] then
      diag(ds,'SEM-DUPLICATE-SCHEMA-VARIABLE','error',
        'Duplicate schema variable '..original,field.span or options.span)
    else
      all[k] = true
      if (not keep or keep[k]) and not (drop and drop[k]) then
        local target = renames[k] or original
        local targetkey = key(target)
        if seen[targetkey] then
          diag(ds,'SEM-203','error','Input RENAME= creates duplicate variable '..target,options.span)
        else
          seen[targetkey] = true
          local col = type(field) == 'table' and copy(field) or {name=original}
          col.original_name = original
          col.name, col.identifier = target, S.identifier(target)
          result.columns[#result.columns+1] = col
        end
      elseif renames[k] then
        diag(ds,'SEM-RENAMED-EXCLUDED-INPUT','error',
          'Input variable '..original..' is both excluded and renamed',options.span)
      end
    end
  end
  for k in pairs(renames) do
    if not all[k] then
      diag(ds,'SEM-UNKNOWN-RENAME-SOURCE','error',
        'Input RENAME= refers to a variable absent from the schema: '..k,options.span)
    end
  end
  for k in pairs(keep or {}) do
    if not all[k] then
      diag(ds,'SEM-UNKNOWN-KEEP-SOURCE','warning',
        'Input KEEP= refers to a variable absent from the schema: '..k,options.span)
    end
  end
  result.variables = result.columns
  return result, ds
end

local function statement_kind(st)
  local k = st.kind or st.tag or st.node_type or ''
  return type(k) == 'string' and k:lower() or ''
end
local function declaration_list(st)
  return st.declarations or st.variables or st.vars or {}
end
local function target_name(st)
  local target = st.target or st.name or st.variable
  if type(target) == 'table' and (target.kind or target.tag) then
    return target.name or target.identifier or target.key or target.value
  end
  return target
end

--- @param data_step_ast table
--- @param scope table|nil an S.new_scope() instance (created if nil)
--- @param opts table|nil schema_provider follows S.load_schema contract
--- @return table VariableModel, table Diagnostic[]
function V.analyze_data_step(data_step_ast, scope, opts)
  local step = data_step_ast or {}
  opts = opts or {}
  local active
  if scope and type(scope.define_variable) == 'function' then
    active = scope
  else
    active = S.new_scope(nil, {kind='data_step',default_libref=opts.default_libref})
  end
  local ds = {}
  local initial_unresolved = #active.unresolved
  local model = {
    pdv={}, output_columns={}, temporary={}, input_mappings={}, input_union={},
    set_groups={}, rename_map={}, keep_drop={}, output_models={},
    deferred_constraints={}, execution_order={}, by_name={}, by_id={},
    expression_annotations={}, scope=active, complete=true,
  }
  local next_id = 0
  local next_statement = 0
  local unknown_inputs = {}
  local by_keys = {}
  local function defer(item)
    model.complete = false
    model.deferred_constraints[#model.deferred_constraints+1] = item
    active.unresolved[#active.unresolved+1] = item
  end
  local function provenance(sym, origin, span, attrs)
    local p = {source=origin,span=span,attributes=copy(attrs)}
    sym.provenance[#sym.provenance+1] = p
    sym.origins[#sym.origins+1] = p
    sym.declarations[#sym.declarations+1] = {span=span,raw=sym.raw,attributes=copy(attrs)}
  end
  local function note_conflict(v, attribute, old, new, origin, span, severity, code)
    local earlier = v.attribute_sources[attribute]
    local c = {attribute=attribute, first_value=old, second_value=new,
      first_span=earlier and earlier.span or v.declaration_span,
      second_span=span, first_source=earlier and earlier.origin, second_source=origin}
    v.conflicts[#v.conflicts+1] = c
    diag(ds,code or 'SEM-CONFLICTING-ATTRIBUTE',severity or 'error',
      'Conflicting '..attribute..' for '..v.name..'; first established value retained',
      span, {{message='First established here',span=c.first_span}})
  end
  local function normalize_attrs(attrs)
    attrs = attrs or {}
    local t = canonical_type(attrs.type, attrs.length)
    local length = size_of(t, attrs.length)
    if attrs.type == nil and attrs.length ~= nil then
      -- A bare length without a type is not unconditionally numeric: parser
      -- must preserve the explicit '$' marker if it denotes character.
      t = T.UNKNOWN
    end
    return {type=t, length=length, format=attrs.format, informat=attrs.informat,
      type_established=attrs.type~=nil and type_kind(t)~='unknown',
      length_established=attrs.length~=nil or (T.is_character(t) and t.length~=nil)}
  end
  local function introduce(n, attrs, origin, span, flags, context)
    local id = ident(n)
    if not id then
      diag(ds,'SEM-INVALID-VARIABLE','error','Variable declaration has no valid name',span)
      return nil
    end
    local k = id.key
    local ok_attrs, a = pcall(normalize_attrs, attrs)
    if not ok_attrs then
      diag(ds,'SEM-INVALID-ATTRIBUTE','error',
        'Invalid variable attributes for '..id.raw..': '..tostring(a),span)
      a = normalize_attrs(nil)
    end
    local v = model.by_name[k]
    if v then
      local old_storage, new_storage = storage(v.type), storage(a.type)
      if a.type_established then
        if old_storage~='unknown' and new_storage~=old_storage then
          note_conflict(v,'type',v.type,a.type,origin,span,'error','SEM-210')
        elseif old_storage=='unknown' then
          v.type = type_for(a.type, v.length or a.length)
          v.attribute_sources.type = attribute_source(origin,span,a.type)
        elseif type_kind(v.type)=='numeric' and
          type_kind(a.type)~='numeric' and new_storage=='numeric' then
          -- Date/time meaning refines the existing SAS numeric storage, not
          -- its physical type; DATE formats remain tracked independently.
          v.type = a.type
        end
      end
      local declared_length = a.length
      if a.length_established and declared_length then
        if v.length ~= nil and v.length ~= declared_length then
          local severity = 'warning'
          if context == 'input' and opts.varlenchk == 'error' then severity='error' end
          if context == 'input' and opts.varlenchk == 'nowarn' then severity='info' end
          note_conflict(v,'length',v.length,declared_length,origin,span,severity,'SEM-211')
        elseif v.length == nil then
          v.length = declared_length
          v.attribute_sources.length = attribute_source(origin,span,declared_length)
        end
      end
      for _,attribute in ipairs({'format','informat'}) do
        if a[attribute]~=nil then
          v[attribute] = a[attribute]
          v.attribute_sources[attribute] = attribute_source(origin,span,a[attribute])
        end
      end
      if v.format and T.is_numeric(v.type) then
        v.type = T.apply_format_hint(v.type,v.format)
      end
      if T.is_character(v.type) and v.length then v.type = T.character(v.length) end
      if flags and flags.retained then v.retained = true end
      if origin ~= 'retain' and v.retained_declared_only then
        v.retained_declared_only, v.output = false, true
      end
      provenance(v,origin,span,attrs)
      return v
    end
    next_id = next_id + 1
    local t = a.type
    if a.type_established and T.is_numeric(t) and not a.length then a.length=8 end
    local fields = {
      identifier=id, id='v'..next_id, type=type_for(t,a.length), length=a.length,
      format=a.format, informat=a.informat, span=span,
      temporary=flags and flags.temporary or false,
      automatic=flags and flags.automatic or false,
      retained=flags and flags.retained or false,
    }
    v = S.new_variable_symbol(fields)
    v.output_name = spelling(id)
    v.attribute_sources = {}
    if a.type_established then v.attribute_sources.type = attribute_source(origin,span,t) end
    if a.length_established or (T.is_numeric(t) and a.type_established) then
      v.attribute_sources.length = attribute_source(origin,span,a.length)
    end
    for _,attribute in ipairs({'format','informat'}) do
      if a[attribute]~=nil then v.attribute_sources[attribute]=attribute_source(origin,span,a[attribute]) end
    end
    v.origins, v.versions, v.version = {}, {}, 0
    v.declarations = {} -- one declaration record per actual defining reference
    if origin == 'retain' then
      -- SAS does not write a variable mentioned only in RETAIN without
      -- an initial value or any other defining statement.
      v.retained_declared_only, v.output = true, false
    end
    provenance(v,origin,span,attrs)
    if v.format and T.is_numeric(v.type) then v.type = T.apply_format_hint(v.type,v.format) end
    local placed, errors = active:define_variable(v)
    append(ds,errors)
    if placed ~= v then
      -- A provided scope may already contain names from prior semantic passes.
      -- Maintain the shared scope's symbol as the sole identity.
      v = placed
      v.id = v.id or 'v'..next_id
      v.versions = v.versions or {}
      v.version = v.version or 0
      v.attribute_sources = v.attribute_sources or {}
      v.origins = v.origins or {}
    end
    model.by_name[k] = v
    model.by_id[v.id] = v
    model.pdv[#model.pdv+1] = v
    if v.temporary or v.automatic then model.temporary[#model.temporary+1] = v end
    return v
  end
  local function temporary(n, origin, span)
    local old = model.by_name[key(n)]
    if old and not (old.temporary or old.automatic) then
      diag(ds,'SEM-TEMPORARY-NAME-COLLISION','error',
        'Automatic control variable conflicts with ordinary PDV variable '..old.name,span)
      return old
    end
    return introduce(n,{type=T.NUMERIC,length=8},origin,span,
      {temporary=true,automatic=true})
  end
  temporary('_N_','automatic:_N_')
  temporary('_ERROR_','automatic:_ERROR_')

  local function load_input_schema(source, ref)
    if source.schema then return source.schema, {} end
    local existing = active:lookup_dataset(ref)
    if existing and existing.schema_state=='known' then return existing.schema, {} end
    if opts.schema_provider then return S.load_schema(ref,opts.schema_provider) end
    return {state='unknown'}, {}
  end
  local function register_input(source, group, span)
    local ref = source_ref(source)
    if not ref then
      diag(ds,'SEM-INVALID-DATASET','error','SET/MERGE source has no dataset reference',span)
      return
    end
    local ok, dataset_ref = pcall(S.dataset_ref,ref)
    if not ok then
      diag(ds,'SEM-INVALID-DATASET','error','Invalid SET/MERGE dataset reference',span)
      return
    end
    local options = source.options or dataset_ref.options or {}
    local schema, schema_ds = load_input_schema(source,dataset_ref)
    append(ds,schema_ds)
    local dataset = S.new_dataset_symbol(dataset_ref,schema)
    active:define_dataset(dataset)
    for _,issue in ipairs(dataset.schema_conflicts or {}) do
      diag(ds,issue.code,'error','Duplicate variable in input schema',span)
    end
    local transformed, option_ds = V.apply_dataset_options(schema,options)
    -- Avoid repeating the load_schema unknown warning for the same source.
    if transformed.state=='unknown' and #schema_ds>0 then
      for _,d in ipairs(option_ds) do
        if d.code~='SEM-201' then ds[#ds+1]=d end
      end
    else append(ds,option_ds) end
    local mapping = {dataset=S.dataset_key(dataset_ref,active.opts.default_libref),
      ref=dataset_ref, group=group.id, kind=group.kind,
      options=copy(options), columns={}, unknown=transformed.state=='unknown',
      absent_variable_ids={}, present_ids={}}
    model.input_mappings[#model.input_mappings+1] = mapping
    group.mappings[#group.mappings+1] = mapping
    if mapping.unknown then
      unknown_inputs[#unknown_inputs+1] = mapping
      defer({kind='input_schema',dataset=mapping.dataset,options=copy(options),
        group=group.id,span=source.span or span})
    else
      for _,field in ipairs(transformed.columns) do
        local orig = field.original_name
        local v = introduce(field.identifier or field.name, field,
          'input:'..mapping.dataset, source.span or span, nil,'input')
        if v then
          mapping.columns[#mapping.columns+1] = {
            source_name=orig, pdv_name=v.name, variable_id=v.id,
            source_key=key(orig), pdv_key=v.key,
          }
          mapping.present_ids[v.id] = true
          if not group.union_ids[v.id] then
            group.union_ids[v.id] = true
            group.variable_ids[#group.variable_ids+1]=v.id
          end
          if not model._input_ids[v.id] then
            model._input_ids[v.id] = true
            model.input_union[#model.input_union+1] = v
          end
        end
      end
    end
    local inv = options.in_var or options['in'] or source.in_var
    if inv then temporary(inv,'IN=:'..mapping.dataset,span) end
  end
  local function assign(st, k, span, index)
    local n = target_name(st)
    local value = st.expr or st.value or st.expression
    local typ, annotations, inferred_ds
    if k=='sum' or k=='sum_statement' then
      typ, annotations, inferred_ds = T.NUMERIC, {}, {}
    elseif type(value)=='table' then
      local env = {}
      for kk,v in pairs(model.by_name) do env[kk] = v.type end
      function env:resolve(reference)
        local v = model.by_name[key(reference)]
        return v and v.type or T.UNKNOWN
      end
      local inferred, returned_type, returned_annotations, returned_ds =
        pcall(T.infer_expr,value,env,opts)
      if inferred then
        typ, annotations, inferred_ds = returned_type, returned_annotations, returned_ds
      else
        typ, annotations, inferred_ds = T.UNKNOWN, {}, {}
        diag(ds,'SEM-EXPRESSION-INFERENCE-FAILED','error',
          'Expression inference failed: '..tostring(returned_type),value.span or span)
      end
    elseif type(value)=='number' then
      typ, annotations, inferred_ds = T.NUMERIC, {}, {}
    elseif type(value)=='string' then
      typ, annotations, inferred_ds = T.character(math.max(1,#value)), {}, {}
    else
      typ, annotations, inferred_ds = T.UNKNOWN, {}, {}
    end
    append(ds,inferred_ds)
    model.expression_annotations[index] = annotations
    -- A later assignment does not re-establish character length. It uses the
    -- PDV's existing length (possibly truncating the assigned value).
    local prior = model.by_name[key(n)]
    local inferred_length = T.is_character(typ) and typ.length or nil
    local initial = not prior
    local v
    if initial then
      v = introduce(n,{type=typ,length=inferred_length},k,span,
        (k=='sum' or k=='sum_statement') and {retained=true} or nil)
    else
      v = introduce(n,nil,k,span)
      if v and type_kind(typ)~='unknown' and storage(v.type)~='unknown'
         and storage(v.type)~=storage(typ) then
        diag(ds,'SEM-ASSIGNMENT-CONVERSION','warning',
          'Assignment to '..v.name..' requires SAS type conversion',span)
      end
      if v and storage(v.type)=='unknown' and type_kind(typ)~='unknown' then
        -- Attribute becomes known only if the first reference did not fix it.
        v = introduce(n,{type=typ,length=inferred_length},k..':resolved',span)
      end
      if v and inferred_length and v.length and inferred_length>v.length then
        diag(ds,'SEM-POSSIBLE-TRUNCATION','warning',
          'Character expression can exceed established length of '..v.name,span)
      end
    end
    if not v then return end
    if k=='sum' or k=='sum_statement' then v.retained=true end
    v.version = v.version + 1
    v.versions[#v.versions+1] = {version=v.version, index=index,kind=k,
      span=span, expr=value, variable_id=v.id}
    if type_kind(v.type)=='unknown' or (T.is_character(v.type) and not v.length) then
      defer({kind='expression_attribute',variable_id=v.id,name=v.name,
        missing_type=type_kind(v.type)=='unknown',
        missing_length=T.is_character(v.type) and not v.length,span=span})
    end
  end
  local function declarations(st,k,span)
    for _,entry in ipairs(declaration_list(st)) do
      local d = type(entry)=='table' and entry or {name=entry}
      local attrs
      if k=='format' then attrs={format=d.format or d.value or st.format}
      elseif k=='informat' then attrs={informat=d.informat or d.value or st.informat}
      else attrs={type=d.type,length=d.length,format=d.format,informat=d.informat}
      end
      if k=='length' and attrs.type==nil and d.character then attrs.type=T.CHARACTER end
      if k=='length' and attrs.type==nil and attrs.length then attrs.type=T.NUMERIC end
      introduce(d.name or d.identifier,attrs,k,entry.span or span)
    end
  end
  local function process(st)
    if type(st)~='table' then return end
    local k, span = statement_kind(st), st.span
    next_statement = next_statement + 1
    local index = next_statement
    model.execution_order[#model.execution_order+1]={index=index,kind=k,span=span,ast=st}
    if k=='set' or k=='merge' then
      local group = {id=#model.set_groups+1,kind=k,mappings={},variable_ids={},union_ids={},
        span=span, order=index}
      model.set_groups[#model.set_groups+1] = group
      for _,src in ipairs(st.sources or st.datasets or {}) do
        register_input(type(src)=='table' and src or {name=src},group,span)
      end
      for _,mapping in ipairs(group.mappings) do
        if not mapping.unknown then
          for _,vid in ipairs(group.variable_ids) do
            if not mapping.present_ids[vid] then
              mapping.absent_variable_ids[#mapping.absent_variable_ids+1]=vid
            end
          end
        else
          defer({kind='input_schema_alignment',dataset=mapping.dataset,group=group.id,span=span})
        end
      end
      -- END= belongs to the SET/MERGE statement, not to every source.
      local end_var=st.end_var or st.end_name or
        (st.options and (st.options.end_var or st.options['end']))
      if end_var then temporary(end_var,'END=',span) end
      if st.in_var then temporary(st.in_var,'IN=',span) end
      if k=='merge' then
        group.requires_merge_semantics=true
        -- A separate semantic validation pass determines if its BY match
        -- behavior is implementable; never call this an SQL join here.
      end
    elseif k=='assign' or k=='assignment' or k=='sum' or k=='sum_statement' then
      assign(st,k,span,index)
    elseif k=='length' or k=='attrib' or k=='format' or k=='informat' then
      declarations(st,k,span)
    elseif k=='retain' then
      for _,n in ipairs(list(st.vars or st.variables)) do
        local v=introduce(n,nil,'retain',span,{retained=true})
        if v then v.retained=true end
      end
    elseif k=='by' then
      for _,n in ipairs(list(st.vars or st.variables)) do
        local nk=key(n)
        if nk and not by_keys[nk] then
          by_keys[nk]=true
          temporary('FIRST.'..spelling(n),'BY',span)
          temporary('LAST.'..spelling(n),'BY',span)
        end
        if nk and not model.by_name[nk] then
          defer({kind='by_variable',name=spelling(n),span=span})
        end
      end
    elseif k=='keep' or k=='drop' then
      model.keep_drop[k] = model.keep_drop[k] or {}
      append(model.keep_drop[k],list(st.vars or st.variables))
    elseif k=='rename' then
      local renamed=rename_pairs(st.map or st.pairs or st.rename)
      for k2,n in pairs(renamed) do
        if model.rename_map[k2] and key(model.rename_map[k2])~=key(n) then
          diag(ds,'SEM-RENAME-CONFLICT','error','Multiple output names for '..k2,span)
        end
        model.rename_map[k2] = n
      end
    end
    -- IF/DO introduce no lexical variable scope. Children still determine
    -- compile-time attributes in source order, although runtime paths differ.
    for _,field in ipairs({'then_body','then_statements','else_body','else_statements','body'}) do
      local children=st[field]
      if type(children)=='table' then
        if children.kind or children.tag or children.node_type then process(children)
        else for _,child in ipairs(children) do process(child) end end
      end
    end
  end
  model._input_ids = {}
  for _,st in ipairs(step.statements or {}) do process(st) end
  model._input_ids = nil
  -- Satisfy deferred attribute/BY references that were resolved by later
  -- compile-time declarations. Never clear unknown-schema constraints.
  local outstanding = {}
  for _,constraint in ipairs(model.deferred_constraints) do
    local v = constraint.variable_id and model.by_id[constraint.variable_id]
    local solved = constraint.kind=='expression_attribute' and v and
      type_kind(v.type)~='unknown' and
      (not T.is_character(v.type) or v.length~=nil)
    if constraint.kind=='by_variable' then solved = model.by_name[key(constraint.name)]~=nil end
    if not solved then outstanding[#outstanding+1]=constraint end
  end
  model.deferred_constraints = outstanding
  for i=#active.unresolved,initial_unresolved+1,-1 do
    table.remove(active.unresolved,i)
  end
  append(active.unresolved,outstanding)
  model.complete = #outstanding==0
  for _,v in ipairs(model.pdv) do
    if not v.temporary and not v.automatic and
       (type_kind(v.type)=='unknown' or (T.is_character(v.type) and not v.length)) then
      defer({kind='variable_attribute',variable_id=v.id,name=v.name,
        missing_type=type_kind(v.type)=='unknown',
        missing_length=T.is_character(v.type) and not v.length,span=v.declaration_span})
      diag(ds,'SEM-DEFERRED-ATTRIBUTE','warning',
        'Variable '..v.name..' has unresolved compile-time attributes',v.declaration_span)
    end
  end
  if model.keep_drop.keep and model.keep_drop.drop then
    diag(ds,'SEM-220','error','KEEP and DROP statements cannot both control DATA-step output',step.span)
  end
  -- Deferred input schemas make output completeness unknowable. We can still
  -- show precisely established columns; consumers must check model.complete.
  local function output_for(options)
    options=options or {}
    local result, used = {}, {}
    local keep_stmt,drop_stmt = list_set(model.keep_drop.keep),list_set(model.keep_drop.drop)
    local keep_opt,drop_opt = list_set(options.keep),list_set(options.drop)
    local option_rename=rename_pairs(options.rename)
    if keep_opt and drop_opt then
      diag(ds,'SEM-222','error','Output KEEP= and DROP= cannot both be specified',options.span)
    end
    local eligible_after_statement={}
    for _,v in ipairs(model.pdv) do
      if v.output and not (v.temporary or v.automatic) then
        local first = (not keep_stmt or keep_stmt[v.key]) and not (drop_stmt and drop_stmt[v.key])
        if first then
          local after_statement=model.rename_map[v.key] or (v.identifier.value or v.name)
          local stage_key=key(after_statement)
          if eligible_after_statement[stage_key] then
            diag(ds,'SEM-221','error','RENAME statement creates a duplicate output name '..after_statement,options.span)
          end
          eligible_after_statement[stage_key]=true
          if (not keep_opt or keep_opt[stage_key]) and not (drop_opt and drop_opt[stage_key]) then
            local final = option_rename[stage_key] or after_statement
            local final_key = key(final)
            if used[final_key] then
              diag(ds,'SEM-221','error','Duplicate output column '..final,options.span)
            else
              used[final_key]=true
              -- Snapshot/projection keeps identity; do not mutate the PDV.
              local projected=copy(v)
              projected.source_id=v.id
              projected.output_name=final
              projected.name=final
              projected.key=final_key
              projected.internal_name=v.name
              projected.internal_key=v.key
              projected.source_symbol=v
              result[#result+1]=projected
            end
          end
        end
      end
    end
    if #unknown_inputs==0 then
      for k in pairs(keep_opt or {}) do
        if not eligible_after_statement[k] then
          diag(ds,'SEM-UNKNOWN-OUTPUT-KEEP','warning',
            'Output KEEP= refers to a variable not available after statement renames: '..k,options.span)
        end
      end
      for k in pairs(drop_opt or {}) do
        if not eligible_after_statement[k] then
          diag(ds,'SEM-UNKNOWN-OUTPUT-DROP','warning',
            'Output DROP= refers to a variable not available after statement renames: '..k,options.span)
        end
      end
    end
    for k in pairs(option_rename) do
      if not eligible_after_statement[k] and #unknown_inputs==0 then
        diag(ds,'SEM-UNKNOWN-OUTPUT-RENAME','warning',
          'Output RENAME= source is not available: '..k,options.span)
      end
    end
    return result
  end
  if #unknown_inputs==0 then
    for source_name in pairs(model.rename_map) do
      if not model.by_name[source_name] then
        diag(ds,'SEM-UNKNOWN-STATEMENT-RENAME','warning',
          'RENAME statement references an undefined variable: '..source_name,step.span)
      end
    end
    for _,action in ipairs({'keep','drop'}) do
      for _,mentioned in ipairs(model.keep_drop[action] or {}) do
        if not model.by_name[key(mentioned)] then
          diag(ds,'SEM-UNKNOWN-STATEMENT-'..action:upper(),'warning',
            action:upper()..' statement references an undefined variable: '..tostring(spelling(mentioned)),step.span)
        end
      end
    end
  end
  model.output_columns = output_for(step.output_options)
  for _,dest in ipairs(step.output_datasets or {}) do
    local d=type(dest)=='table' and dest or {name=dest}
    local ref=source_ref(d)
    local k=type(ref)=='string' and ref or (type(ref)=='table' and
      (ref.raw or ref.member and spelling(ref.member))) or nil
    if k then model.output_models[k] = output_for(d.options or (type(ref)=='table' and ref.options)) end
  end
  if #unknown_inputs>0 then
    defer({kind='output_projection',reason='unknown_input_schema',
      outputs=step.output_datasets or {},span=step.span})
  end
  model.valid=not has_errors(ds)
  model.diagnostics=ds
  -- Record diagnostics in the shared scope for downstream semantic passes.
  append(active.diagnostics,ds)
  return model,ds
end

--- Resolve within the DATA-step's internal name space, never output aliases.
--- @param expr table|string
--- @param model table
--- @return table|nil VariableSymbol
function V.resolve_variable_ref(expr, model)
  if not model then return nil end
  if type(expr)=='table' and expr.variable_id then return model.by_id[expr.variable_id] end
  return model.by_name[key(expr)]
end
return V
