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

--- DATA-step IR graph -> dialect SQL statement bundle.
---
--- Accepts lowering.lua's IRSubgraph / IRProgram (Emit roots), including the
--- optimizer's equivalent graph, and nodes.lua's Program (Output roots).
--- SSA version IDs, NOT SAS variable spellings, identify intermediate values.
--- All SAS expression semantics are delegated to expressions.emit(expr, ctx).
---
--- Required adapter API:
---   dialect.quote_identifier(name) -> quoted_identifier
---   dialect.type_name(semantic_type) -> sql_type
---   dialect.create_table_as(quoted_target, query, columns, ctx) -> sql
---     OR .select_into(...) OR .create_table(...) + .insert_select(...)
--- Optional adapter API:
---   .quote_table(name), .render_cast(sql, type), .render_null(type, code, node),
---   .stateful_items(node, {order, bindings, resolve_version, emit_expr,
---                          dialect, columns, plan}) -> { {version_id,sql,type}, ... }
--- When a stateful plan has no real order metadata, throw an INTERNAL invariant
--- error. When the dialect cannot safely implement a stateful operator, diagnose.
---@module sas2pyspark.transpilers.datastep
local M = {}
local python = require('sas2pyspark.transpilers.python')
local py_literal = python.literal
local spark_layout = require('sas2pyspark.transpilers.spark_layout')
local spark_output = require('sas2pyspark.dialects.spark_output')
local datalines_csv = require('sas2pyspark.transpilers.datalines_csv')
local calendar = require('sas2pyspark.transpilers.native_temporal')
local calendars = require('sas2pyspark.transpilers.temporal_frames')
local row_counter = require('sas2pyspark.ir.idiomatic').row_counter

local function diagnostic(code, message, span, severity)
  return {code=code, severity=severity or 'error', message=message,
    span=span, notes={}, hints={}}
end
local function span(n)
  return type(n)=='table' and ((n.origin and n.origin.span) or n.span) or nil
end
local function name(n)
  if type(n)=='table' then return n.raw or n.name or n.key end
  return n
end
local function lower(s) return string.lower(tostring(s)) end
local function version(v) if v~=nil then return tostring(v) end end
local function quote(d,n)
  n=name(n)
  assert(type(n)=='string' and n~='', 'invalid SQL identifier in validated IR')
  return d.quote_identifier(n)
end
local function table_name(d,n)
  if d.quote_table then return d.quote_table(n) end
  if type(n)=='table' and n.parts then n=n.parts end
  if type(n)=='table' then
    local parts={}; for _,part in ipairs(n) do parts[#parts+1]=quote(d,part) end
    assert(#parts>0,'empty dataset identifier');return table.concat(parts,'.')
  end
  assert(type(n)=='string' and n~='', 'dataset name required')
  -- An unqualified SAS name literal must be resolved to a structured
  -- Identifier by the semantic phase if it contains a literal dot.
  local parts={}; for part in n:gmatch('[^.]+') do parts[#parts+1]=quote(d,part) end
  return table.concat(parts,'.')
end
local function errors(ds)
  for _,d in ipairs(ds) do
    if d.severity=='error' or d.severity=='fatal' then return true end
  end
  return false
end
local function shallow(v)
  local out={};for k,x in pairs(v) do out[k]=x end;return out
end
local function copy_columns(cols)
  local out={};for i,c in ipairs(cols or {}) do out[i]=shallow(c) end;return out
end
local function input(n) return n.input or (n.inputs and n.inputs[1]) end
local function is_helper(c, internals, debug)
  if debug then return false end
  -- The updated lowering registers compiler helpers by identity/annotation,
  -- not by a magic prefix. A user variable named __sas_ir_* is legitimate.
  local a=c.attributes or {}
  if c.helper==true or c.is_helper==true or c.compiler_generated==true or
     c.internal==true or c.is_internal==true or c.internal_column==true or
     c.generated_by=='compiler' or c.temporary==true or c.automatic==true or
     a.helper==true or a.is_helper==true or a.compiler_generated==true or
     a.internal==true then return true end
  local entry=type(c.name)=='string' and internals[lower(c.name)]
  if entry then
    -- Version-specific registration never hides another SSA identity.
    return entry==true or (c.version_id~=nil and
      entry[version(c.version_id)]==true)
  end
  return false
end
local function reserve_names(ir, used)
  local seen={}
  local function add(v)
    if type(name(v))=='string' then used[lower(name(v))]=true end
  end
  local function visit(n)
    if type(n)~='table' or seen[n] then return end
    seen[n]=true
    for _,c in ipairs(n.columns or n.schema or {}) do
      add(c.name);add(c.source_name)
    end
    for _,a in ipairs(n.assignments or {}) do add(a.name) end
    if type(n.target)=='table' then add(n.target.name) end
    if n.dataset then add(n.dataset) end
    if n.source then add(n.source.name or n.source.dataset) end
    visit(n.input); visit(n.then_input);visit(n.else_input)
    for _,x in ipairs(n.inputs or {}) do visit(x) end
  end
  if ir.kind=='IRProgram' then
    for _,g in ipairs(ir.subgraphs or {}) do
      for _,r in ipairs(g.roots or {}) do visit(r) end
    end
  elseif ir.kind=='IRSubgraph' then
    for _,r in ipairs(ir.roots or {}) do visit(r) end
  elseif ir.kind=='Program' then
    for _,r in ipairs(ir.outputs or {}) do visit(r) end
  end
end

local function planner(ctx, ir, ds)
  local p={dialect=ctx.dialect, expressions=ctx.expressions,
    ctx=ctx, diagnostics=ds, reserved={}, serial=0,
    readable=ctx.dialect.name=='pyspark' and ctx.options and ctx.options.spark_code_style=='clean',
    version_alias={}, ctes={}, memo={}, active={}, internals={},live={},expansions={},assignments={}}
  -- IRSubgraph.internal_columns is step-local; IRProgram-wide helper names
  -- must not suppress an unrelated step's user column.
  for _,h in ipairs(ir.internal_columns or {}) do
    local n=type(h)=='table' and h.name or h
    if type(n)=='string' then
      local key=lower(n)
      if type(h)=='table' and h.version_id then
        if p.internals[key]~=true then
          p.internals[key]=p.internals[key] or {}
          p.internals[key][version(h.version_id)]=true
        end
      else p.internals[key]=true end
    end
  end
  reserve_names(ir,p.reserved)
  function p:unique(prefix)
    repeat
      self.serial=self.serial+1
      local s='__sas_'..prefix..'_'..self.serial
      if self.native_names then
        s=prefix
        if self.reserved[lower(s)] then s=prefix..'_'..self.serial end
      end
      if not self.reserved[lower(s)] then
        self.reserved[lower(s)]=true
        return s
      end
    until false
  end
  local function label(name,fallback)
    local text=name and name:lower():gsub('[^%w_]+','_'):sub(1,36)
    return text and text:find('%w') and text or fallback
  end
  function p:alias(v,name)
    v=assert(version(v),'validated IR missing variable version')
    if not self.version_alias[v] then
      self.version_alias[v]=self:unique(self.readable and label(name,'value') or 'v')
    end
    return self.version_alias[v]
  end
  function p:err(code,msg,n)
    self.diagnostics[#self.diagnostics+1]=diagnostic(code,msg,span(n))
    return nil
  end
  -- Convert lowering.lua's typed SSA expression representation into the
  -- public expressions.lua representation. This is a shape bridge, not an
  -- SQL expression renderer: all operators, literals, predicates and SAS
  -- missing-value semantics remain with expressions.emit/emit_predicate.
  function p:normalize(e,st,n)
    if type(e)~='table' then
      return self:err('SQL-EXPR-IR','Expected structured expression',n)
    end
    local kind=e.kind
    local out={span=span(e) or span(n),semantics=shallow(e.semantics or {})}
    -- lowering(5).lua deliberately preserves validated semantic attributes.
    -- Do not discard them at this boundary: arithmetic missing handling,
    -- character padding, comparison mode and function-kind are authoritative.
    local semantic_keys={
      'comparison_semantics','comparison_mode','operand_type','comparison_type',
      'character_mode','character_length','missing_arithmetic','function_kind',
      'predicate_type','missing_policy','null_represents_ordinary_missing',
      'to_type','literal_kind','value_type','type','pure','total','deterministic',
      'negated','integer_range','resolved_signature','resolved_type','coercion','coercions',
    }
    for _,key in ipairs(semantic_keys) do
      if e[key]~=nil then out[key]=e[key] end
    end
    local typ=e.value_type or e.type
    local typekind=type(typ)=='table' and typ.kind or typ
    if typekind=='boolean' then out.semantics.predicate_type='boolean'
    elseif typekind=='numeric' or typekind=='number' then
      out.semantics.predicate_type=out.semantics.predicate_type or 'numeric'
    end
    if kind=='variable' or kind=='Column' or kind=='identifier' then
      -- Never fall back to the variable spelling: it might refer to a
      -- previously overwritten PDV version.
      local v=version(e.version_id)
      local reference=st.references and st.references[v]
      if reference then
        out.kind='identifier'
        out.identifier=reference
        return out
      end
      local alias=v and st.bindings[v]
      if not alias then
        return self:err('SQL-REF-001','Unresolved SSA version '..tostring(v),e)
      end
      out.kind='identifier';out.identifier={name=alias};return out
    elseif kind=='literal' or kind=='Literal' then
      if self.ctx.macro_parameters and e.macro_parts then
        out.kind,out.function_id,out.args='call','SAS_BOUND_VALUE',{}
        out.parameter=require('sas2pyspark.transpilers.macro_parameters').register(self.ctx.macro_parameters,e,self.dialect)
        return out
      end
      out.kind='literal';out.value=e.value;out.value_type=typ
      return out
    elseif kind=='missing' or kind=='Missing' then
      local code=e.missing_code or e.code or e.missing_kind or '.'
      if code=='ordinary' then code='.' end
      if code=='blank' then
        if typekind~='character' then
          return self:err('SQL-EXPR-MISSING','Blank missing must have character type',e)
        end
        local len=type(typ)=='table' and tonumber(typ.length) or nil
        if len and (len<1 or len%1~=0) then
          return self:err('SQL-EXPR-MISSING','Invalid SAS character length',e)
        end
        out.kind='literal';out.value=string.rep(' ',len or 1)
        out.value_type=typ;return out
      end
      if type(code)=='string' and #code==1 and code:match('^[A-Z_]$') then
        code='.'..code
      end
      out.kind='missing';out.missing_code=code;out.value_type=typ
      out.null_represents_ordinary_missing=
        e.null_represents_ordinary_missing or self.ctx.null_represents_ordinary_missing
      return out
    elseif kind=='binary' or kind=='Binary' then
      out.kind='binary';out.op=e.op or e.operator
      out.left=self:normalize(e.left,st,n);if not out.left then return nil end
      out.right=self:normalize(e.right,st,n);if not out.right then return nil end
      local op=type(out.op)=='string' and out.op:lower()
      local comparisons={['=']=true,['==']=true,['eq']=true,['ne']=true,
        ['^=']=true,['~=']=true,['<>']=true,['<']=true,['<=']=true,
        ['>']=true,['>=']=true}
      if comparisons[op] then
        -- Never overwrite an explicit validated comparison mode. Only the
        -- DATA-step default is SAS; the expression emitter owns its semantics.
        out.semantics.comparison=out.semantics.comparison or
          e.comparison_semantics or e.comparison_mode or 'sas'
        local lefttype=e.left and (e.left.type or e.left.value_type)
        local t=type(lefttype)=='table' and lefttype.kind or lefttype
        out.semantics.operand_type=out.semantics.operand_type or
          e.operand_type or e.comparison_type or t
        out.semantics.predicate_type='boolean'
      elseif op=='and' or op=='or' then
        out.semantics.predicate_type='boolean'
      end
      return out
    elseif kind=='unary' or kind=='Unary' then
      out.kind='unary';out.op=e.op or e.operator
      out.operand=self:normalize(e.operand,st,n);return out.operand and out or nil
    elseif kind=='cast' or kind=='Cast' then
      out.kind='cast';out.target_type=e.target_type
      out.operand=self:normalize(e.operand,st,n);return out.operand and out or nil
    elseif kind=='call' or kind=='Call' then
      out.kind='call';out.name=e.name or e.function_id
      if self.ctx.function_names and self.ctx.function_names[out.name] then
        out.name=self.ctx.function_names[out.name]
      end
      out.args={}
      for _,arg in ipairs(e.args or {}) do
        local a=self:normalize(arg,st,n);if not a then return nil end
        out.args[#out.args+1]=a
      end
      return out
    elseif kind=='is_missing' or kind=='MissingPredicate' then
      out.kind='is_missing';out.negated=e.negated==true
      out.operand=self:normalize(e.operand,st,n)
      out.semantics.predicate_type='boolean'
      return out.operand and out or nil
    elseif kind=='conditional' or kind=='Case' or kind=='case' then
      out.kind='case';out.branches={}
      if kind=='conditional' then
        local predicate=self:normalize(e.test,st,n)
        local yes=self:normalize(e.if_true,st,n)
        local no=self:normalize(e.if_false,st,n)
        if not predicate or not yes or not no then return nil end
        out.branches={{when=predicate,then_expr=yes}};out.else_expr=no
      else
        for _,b in ipairs(e.branches or {}) do
          local predicate=self:normalize(b.when,st,n)
          local value=self:normalize(b.then_expr,st,n)
          if not predicate or not value then return nil end
          out.branches[#out.branches+1]={when=predicate,then_expr=value}
        end
        if e.else_expr then
          out.else_expr=self:normalize(e.else_expr,st,n)
          if not out.else_expr then return nil end
        end
      end
      return out
    elseif kind=='predicate' then
      out.kind='predicate'
      out.operand=self:normalize(e.operand,st,n)
      return out.operand and out or nil
    elseif kind=='like' then
      out.kind='like'
      out.value=self:normalize(e.value,st,n)
      out.pattern=self:normalize(e.pattern,st,n)
      out.escape,out.escape_backslashes=e.escape,e.escape_backslashes
      return out.value and out.pattern and out or nil
    elseif kind=='between' or kind=='Between' then
      out.kind='between'
      out.value=self:normalize(e.value,st,n)
      out.low=self:normalize(e.low,st,n)
      out.high=self:normalize(e.high,st,n)
      if not out.value or not out.low or not out.high then return nil end
      out.semantics.comparison=out.semantics.comparison or
        out.comparison_semantics or out.comparison_mode or 'sas'
      local t=e.value and (e.value.type or e.value.value_type)
      out.semantics.operand_type=out.semantics.operand_type or
        out.operand_type or out.comparison_type or
        (type(t)=='table' and t.kind or t)
      out.semantics.predicate_type='boolean'
      return out
    elseif kind=='in_list' or kind=='InList' then
      out.kind='in_list';out.value=self:normalize(e.value,st,n)
      out.values={}
      for _,item in ipairs(e.values or {}) do
        local value=self:normalize(item,st,n)
        if not value then return nil end
        out.values[#out.values+1]=value
      end
      if not out.value then return nil end
      out.semantics.comparison=out.semantics.comparison or
        out.comparison_semantics or out.comparison_mode or 'sas'
      local t=e.value and (e.value.type or e.value.value_type)
      out.semantics.operand_type=out.semantics.operand_type or
        out.operand_type or out.comparison_type or
        (type(t)=='table' and t.kind or t)
      out.semantics.predicate_type='boolean'
      return out
    end
    return self:err('SQL-EXPR-IR','Unknown expression kind '..tostring(kind),e)
  end
  function p:emit_expression(e,st,n,is_predicate)
    local mod=self.expressions
    local fn=is_predicate and mod.emit_predicate or mod.emit
    if type(fn)~='function' then
      return self:err('SQL-EXPR-001','Expression emitter lacks '..
        (is_predicate and 'emit_predicate' or 'emit'),n)
    end
    local normalized=self:normalize(e,st,n)
    if not normalized then return nil end
    local opts=shallow(self.ctx.options or {})
    opts.missing_policy=opts.missing_policy or self.ctx.missing_policy
    local expr_ctx={dialect=self.dialect,options=opts,
      missing_policy=opts.missing_policy,
      function_registry=self.ctx.function_registry,functions=self.ctx.functions}
    local ok,sql,extra=pcall(fn,normalized,expr_ctx)
    if not ok then return self:err('SQL-EXPR-002',tostring(sql),n) end
    for _,item in ipairs(extra or {}) do self.diagnostics[#self.diagnostics+1]=item end
    if type(sql)~='string' or sql=='' then
      if not errors(extra or {}) then
        self:err('SQL-EXPR-003','Expression emitter returned no SQL',n)
      end
      return nil
    end
    return sql
  end
  function p:expr(e,st,n) return self:emit_expression(e,st,n,false) end
  function p:predicate(e,st,n)
    if self.dialect.name=='pyspark' and type(e)=='table' and e.kind=='literal' and not (self.ctx.macro_parameters and e.macro_parts) then
      if type(e.value)=='boolean' then return e.value and 'TRUE' or 'FALSE' end
      if type(e.value)=='number' then return e.value~=0 and 'TRUE' or 'FALSE' end
    end
    return self:emit_expression(e,st,n,true)
  end
  function p:ref(st,v,n)
    local a=st.bindings[version(v)]
    if not a then
      return self:err('SQL-REF-001','Unresolved SSA version '..tostring(v),n)
    end
    return quote(self.dialect,a)
  end
  function p:columns_sql(st, q)
    local parts={}
    for _,c in ipairs(st.columns) do
      parts[#parts+1]=q..'.'..quote(self.dialect,c.alias)..' AS '..quote(self.dialect,c.alias)
    end
    return parts
  end
  function p:prune(st, needed)
    if not needed then return st end
    local out=shallow(st)
    out.columns,out.bindings={},{}
    if st.block then
      out.block=shallow(st.block)
      out.block.computed={}
    end
    for _,c in ipairs(st.columns) do
      local v=c.version_id
      if (v and needed[v]) or (not v and needed[c.alias]) then
        out.columns[#out.columns+1]=c
        if v then
          out.bindings[v]=c.alias
          if st.block and st.block.computed[v] then out.block.computed[v]=true end
        end
      end
    end
    -- If materialization is already cached, the relation still contains the
    -- old projection. Its extra columns are invisible to subsequent stages.
    return out
  end
  function p:select_block(block,fields,extra)
    local where=shallow(block.where)
    if extra then where[#where+1]=extra end
    return 'SELECT '..(#fields==0 and '1' or table.concat(fields,', '))..block.from..
      (#where>0 and ' WHERE '..table.concat(where,' AND ') or '')
  end
  function p:block_fields(st,columns,project)
    local fields={}
    for i,col in ipairs(columns or st.columns) do
      local source=columns and st.bindings[version(col.version_id)] or col.alias
      local value=st.block.values[source]
      local alias=quote(self.dialect,columns and col.name or col.alias)
      fields[i]=project and project(i,col.name,value) or (value==alias and alias or value..' AS '..alias)
    end
    return fields
  end
  function p:materialize(st)
    if not st.block and not st.union_sql then return st end
    if not st.materialized then
      local sql=st.union_sql or self:select_block(st.block,self:block_fields(st))
      st.materialized=self:stage(sql,st.columns,st.order,st.block and st.block.label)
    end
    return st.materialized
  end
  function p:from(st)
    st=self:materialize(st)
    local relation=st.table_relation and table_name(self.dialect,st.table_relation)
      or quote(self.dialect,st.relation)
    return ' FROM '..relation..' '..quote(self.dialect,'src')
  end
  function p:compact_stage(st)
    if st.block then return st end
    local block={from=self:from(st),where={},values={},computed={}}
    for _,col in ipairs(st.columns) do
      block.values[col.alias]=quote(self.dialect,col.alias)
    end
    return {columns=st.columns,bindings=st.bindings,order=st.order,block=block}
  end
  function p:compact_carry(st, assignment, sql, condition)
    st=self:compact_stage(st)
    local block=shallow(st.block)
    block.values=shallow(block.values)
    block.computed=shallow(block.computed)
    block.where=shallow(block.where)
    local out={columns=copy_columns(st.columns),bindings=shallow(st.bindings),order=st.order,block=block}
    if condition then block.where[#block.where+1]=condition end
    if assignment then
      local v=version(assignment.version_id)
      assert(not out.bindings[v], 'duplicate SSA assignment')
      local alias=self:alias(v,assignment.name)
      block.label=block.label or 'set_'..label(assignment.name,'values')
      out.bindings[v]=alias
      out.columns[#out.columns+1]={version_id=v,alias=alias,type=assignment.type,name=assignment.name}
      block.values[alias],block.computed[v]=sql,true
    end
    return out
  end
  function p:reads_computed(expression, st)
    if not st.block or not next(st.block.computed) then return false end
    local function reads(e)
      if type(e)~='table' then return false end
      if e.version_id and st.block.computed[version(e.version_id)] then return true end
      for k,v in pairs(e) do
        if k~='origin' and k~='resolved_signature' and reads(v) then return true end
      end
      return false
    end
    return reads(expression)
  end
  function p:stage(sql, columns, order, purpose)
    local nm=self:unique(self.readable and (purpose or 'rows') or 'cte')
    self.ctes[#self.ctes+1]=quote(self.dialect,nm)..' AS (\n'..sql..'\n)'
    local bindings={}
    for _,c in ipairs(columns) do
      if c.version_id~=nil then
        assert(not bindings[version(c.version_id)],'duplicate stage SSA version')
        bindings[version(c.version_id)]=c.alias
      end
    end
    return {relation=nm,columns=columns,bindings=bindings,order=order}
  end
  function p:carry(st, extras, where_sql, order, needed)
    local a=quote(self.dialect,'src')
    local visible=self:prune(st,needed)
    local fields=self:columns_sql(visible,a)
    local cols=copy_columns(visible.columns)
    local known=shallow(st.bindings)
    for _,e in ipairs(extras or {}) do
      local v=version(e.version_id)
      if not v then return self:err('SQL-IR-003','Projected version is absent',e.node) end
      if known[v] then return self:err('SQL-IR-004','SSA version assigned twice: '..v,e.node) end
      known[v]=true
      local alias=self:alias(v,e.name)
      fields[#fields+1]=e.sql..' AS '..quote(self.dialect,alias)
      cols[#cols+1]={version_id=v,alias=alias,type=e.type,name=e.name}
    end
    if #fields==0 then
      if self.dialect.name~='pyspark' then return self:err('SQL-IR-005','Stage has no columns') end
      fields[1]='1'
    end
    local sql='SELECT '..table.concat(fields,', ')..self:from(st)
    if where_sql and where_sql~='TRUE' then sql=sql..' WHERE '..where_sql end
    local purpose=extras and extras[1] and 'set_'..label(extras[1].name,'values') or where_sql and 'filter_rows'
    return self:stage(sql,cols,order or st.order,purpose)
  end
  function p:cast(sql,typ,n)
    if not typ then return self:err('SQL-TYPE-001','Type required for SET alignment',n) end
    local d=self.dialect
    if type(d.render_cast)=='function' then return d.render_cast(sql,typ,n) end
    if type(d.cast)=='function' then return d.cast(sql,typ) end
    if type(d.type_name)~='function' then
      return self:err('DIA-TYPE-001','Dialect must provide type_name for alignment',n)
    end
    local ty=d.type_name(typ)
    if type(ty)~='string' or ty=='' then
      return self:err('DIA-TYPE-002','Unsupported SQL type for SET alignment',n)
    end
    return 'CAST('..sql..' AS '..ty..')'
  end
  function p:missing(m,typ,n)
    -- All missing values flow through expressions.lua's explicit policy.
    -- Dialect render_null/render_literal owns their textual representation.
    local sql=self:expr(m,{bindings={}},n)
    return sql and self:cast(sql,typ,n) or nil
  end
  return p
end

local stateful_kinds={Window=true,WindowState=true,QueueState=true,
  GroupFlag=true,RetainedVariable=true,Accumulator=true,LagQueue=true,
  ByGroupBoundary=true}

local render
local function match_merge(p,n)
  local d,plan=p.dialect,n.plan
  if d.name~='pyspark' then return p:err('DIA-MERGE','Match MERGE requires Spark SQL',n) end
  local left,right=render(p,n.inputs[1]),render(p,n.inputs[2])
  if not left or not right then return nil end
  left,right=p:materialize(left),p:materialize(right)
  local function q(name) return quote(d,name) end
  local l,r=q('l'),q('r')
  local left_join=plan.left_only and not plan.left_marker
  local present=q(p:unique('merge_present'))
  local function relation(base,alias,condition)
    return '(SELECT *, 1 AS '..present..p:from(base)..(condition and ' WHERE '..condition or '')..') '..alias
  end
  local function reference(base,alias,id)
    local col=p:ref(base,id,n)
    return col and alias..'.'..col
  end
  local on,group_by={},{}
  for _,key in ipairs(plan.keys) do
    local a,b=reference(left,l,key.left),reference(right,r,key.right)
    if not a or not b then return nil end
    on[#on+1]='('..d.render_partition_key(a,key.type)..' <=> '..d.render_partition_key(b,key.type)..')'
    if plan.check_right_unique then
      group_by[#group_by+1]=d.render_partition_key(reference(right,q('src'),key.right),key.type)
    end
  end
  local unique_condition
  if plan.check_right_unique then
    local duplicate='EXISTS (SELECT 1'..p:from(right)..' GROUP BY '..table.concat(group_by,', ')..
      ' HAVING COUNT(*) > 1)'
    local message=d.render_literal('Duplicate SAS MERGE BY key in '..plan.check_right_unique,{kind='character'})
    unique_condition='CASE WHEN '..duplicate..' THEN CAST(RAISE_ERROR('..message..') AS BOOLEAN) ELSE TRUE END'
  end
  local fields,columns={},{}
  for _,f in ipairs(plan.fields) do
    local target=f.target
    local sql
    if f.left and f.right then
      sql=reference(left,l,f.left)
      if not left_join then
        sql='CASE WHEN '..l..'.'..present..' IS NULL THEN '..reference(right,r,f.right)..' ELSE '..sql..' END'
      end
    else
      local base,alias,id=left,l,f.left
      if not id then base,alias,id=right,r,f.right end
      sql=reference(base,alias,id)
      if f.indicator then sql='COALESCE('..sql..', 0D)' end
      if target.type.kind=='character' and (not left_join or not f.left) then
        local blank=d.render_literal(string.rep(' ',target.type.length),target.type)
        sql='CASE WHEN '..alias..'.'..present..' IS NULL THEN '..blank..' ELSE '..sql..' END'
      end
    end
    local alias=p:alias(target.version_id,target.name)
    fields[#fields+1]=sql..' AS '..q(alias)
    columns[#columns+1]={name=target.name,type=target.type,version_id=target.version_id,alias=alias}
  end
  local markers=plan.markers or {plan.left_marker}
  for i,side in ipairs{l,r} do
    local flag=markers[i]
    if flag then
    local alias=p:alias(flag.version_id,flag.name)
      fields[#fields+1]='CASE WHEN '..side..'.'..present..' IS NULL THEN 0D ELSE 1D END AS '..q(alias)
      columns[#columns+1]={name=flag.name,type=flag.type,version_id=flag.version_id,alias=alias}
    end
  end
  local join=left_join and ' LEFT JOIN ' or ' FULL OUTER JOIN '
  return p:stage('SELECT '..table.concat(fields,', ')..' FROM '..relation(left,l)..
    join..relation(right,r,unique_condition)..' ON '..table.concat(on,' AND ')..
    (plan.right_only and ' WHERE '..l..'.'..present..' IS NULL' or ''),columns,nil,'merge_inputs')
end

local function ordered_keys(p,n,base,order)
  local terms,partition_keys={},{}
  for i,key in ipairs(order.keys) do
    local sql=p:ref(base,key.version_id,n)
    if not sql then return nil end
    if key.type and key.type.kind=='character' then
      sql="RPAD(COALESCE("..sql..", ''), "..key.type.length..", ' ')"
    end
    if order.partition_prefix and i<=order.partition_prefix then
      partition_keys[i]=sql
    else
      terms[#terms+1]=sql..(key.descending and ' DESC' or '')
    end
  end
  local ordered='ORDER BY '..table.concat(terms,', ')
  if #partition_keys>0 then ordered='PARTITION BY '..table.concat(partition_keys,', ')..' '..ordered end
  return ordered
end

local retained_chain
local function ordered_state(p,n,base,plan,order)
  local d=p.dialect
  if d.name~='pyspark' then return p:err('DIA-STATE-001','Ordered DATA-step state requires Spark SQL',n) end
  base=p:materialize(base)
  local ordered=ordered_keys(p,n,base,order)
  if not ordered then return end
  if plan.kind=='by_prefix' then
    local normalized={}
    for i,col in ipairs(plan.prefix) do
      local sql=p:ref(base,col.version_id,n)
      if not sql then return nil end
      normalized[i]=d.render_partition_key(sql,col.type)
    end
    local fields={}
    for _,flag in ipairs(plan.flags) do
      local neighbor=flag.direction=='previous' and 'LAG' or 'LEAD'
      local over=' OVER ('..ordered..')'
      local equal,keys={},{}
      local partitionable=p.ctx.options and p.ctx.options.spark_code_style=='clean'
      for i=1,flag.depth do
        local key=normalized[i]
        keys[i]=key
        if not order.keys[i] or order.keys[i].version_id~=plan.prefix[i].version_id then partitionable=false end
        equal[i]='('..key..' <=> '..neighbor..'('..key..')'..over..')'
      end
      local boundary=partitionable and neighbor..'(1) OVER (PARTITION BY '..table.concat(keys,', ')..
        ' '..ordered..') IS NULL' or neighbor..'(1)'..over..' IS NULL OR NOT ('..table.concat(equal,' AND ')..')'
      local sql='CASE WHEN '..boundary..' THEN 1D ELSE 0D END'
      fields[#fields+1]={name=flag.target.name,type=flag.target.type,version_id=flag.target.version_id,sql=sql}
    end
    return p:carry(base,fields,nil,order)
  end
  local frame=' ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW'
  local target=plan.target
  if plan.kind=='retained_chain' then
    local sql=retained_chain(p,n,base)
    if not sql then return end
    local state=p:unique('retained_state')
    local stage=p:carry(base,{{version_id=state,name=state,sql=sql}},nil,order)
    local alias=p:ref(stage,state,n)
    local columns={}
    for i,op in ipairs(plan.assignments) do
      local col=op.target
      columns[i]={version_id=col.version_id,name=col.name,type=col.type,sql=alias..'.v'..i}
    end
    return p:carry(stage,columns,nil,order)
  elseif row_counter(plan) then
    local sql='CAST(COUNT(*) OVER ('..ordered..frame..') AS DOUBLE)'
    return p:carry(base,{{name=target.name,type=target.type,version_id=target.version_id,sql=sql}},nil,order)
  elseif plan.kind=='end_of_input' then
    local sql='CAST(CASE WHEN LEAD(1) OVER ('..ordered..') IS NULL THEN 1 ELSE 0 END AS DOUBLE)'
    return p:carry(base,{{name=target.name,type=target.type,version_id=target.version_id,sql=sql}},nil,order)
  end
  if plan.kind=='running_sum' or plan.kind=='retain_sum' or plan.kind=='retain_fold' or
      plan.kind=='retain_min' or plan.kind=='retain_max' then
    local running=plan.kind=='running_sum'
    local initial=running and d.render_literal(plan.initial,target.type) or p:expr(plan.initial,base,n)
    if not initial then return end
    initial='CAST('..initial..' AS DOUBLE)'
    local partition=''
    if plan.reset then
      local guard=p:predicate(plan.reset.guard,base,n)
      local value=p:expr(plan.reset.value,base,n)
      if not guard or not value then return end
      local seed=p:unique('sum_seed')
      local segment=p:unique('sum_segment')
      local cast='CAST('..value..' AS DOUBLE)'
      if running then cast='COALESCE('..cast..', 0D)' end
      local seed_sql="CASE WHEN "..guard.." THEN NAMED_STRUCT('value', "..cast..") END"
      base=p:carry(base,{{version_id=seed,name=seed,type=target.type,sql=seed_sql}},nil,order)
      local seed_ref=p:ref(base,seed,n)
      local segment_sql='SUM(CASE WHEN '..seed_ref..' IS NULL THEN 0L ELSE 1L END) OVER ('..ordered..frame..')'
      base=p:carry(base,{{version_id=segment,name=segment,type=target.type,sql=segment_sql}},nil,order)
      local segment_ref=p:ref(base,segment,n)
      partition='PARTITION BY '..segment_ref
      initial="COALESCE(MAX("..seed_ref..") OVER ("..partition.."), NAMED_STRUCT('value', "..initial..")).value"
      partition=partition..' '
    end
    local amount=p:expr(plan.expression,base,n)
    if not amount then return end
    local over=' OVER ('..partition..ordered..frame..')'
    local cast='CAST('..amount..' AS DOUBLE)'
    local sql
    if running then
      sql='SUM(COALESCE('..cast..', 0D))'..over
      if plan.initial~=0 or plan.reset then sql='('..initial..' + '..sql..')' end
      -- As in with_running_state, resume a sum statement after overflow.
      -- Only increments following the first failure enter the array.
      local total,increment,restart=p:unique('sum_total'),p:unique('sum_increment'),p:unique('sum_restart')
      base=p:carry(base,{
        {version_id=total,name=total,type=target.type,sql=d.finite_summary('SUM',sql)},
        {version_id=increment,name=increment,type=target.type,sql='COALESCE('..cast..', 0D)'},
      },nil,order)
      local total_ref=p:ref(base,total,n)
      local previous=' OVER ('..partition..ordered..' ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)'
      base=p:carry(base,{{version_id=restart,name=restart,type={kind='boolean'},
        sql='MAX('..total_ref..' IS NULL)'..previous}},nil,order)
      local later=p:ref(base,restart,n)
      local tail='COLLECT_LIST(CASE WHEN '..later..' THEN '..p:ref(base,increment,n)..' END)'..over
      sql='CASE WHEN '..later..' THEN AGGREGATE('..tail..', 0D, (s, v) -> '..
        d.finite_summary('SUM','(COALESCE(s, 0D) + v)')..') ELSE '..total_ref..' END'
    elseif plan.kind=='retain_min' or plan.kind=='retain_max' then
      local maximum=plan.kind=='retain_max'
      sql=(maximum and 'GREATEST(' or 'LEAST(')..initial..', '..
        (maximum and 'MAX(' or 'MIN(')..cast..')'..over..')'
    elseif plan.kind=='retain_fold' then
      -- Keep missing rows inside the prefix and round after each update.
      local unit=d.render_literal(plan.round_unit,target.type)
      if plan.round_unit_expr and p.ctx.macro_parameters then
        unit=p:expr(plan.round_unit_expr,base,n)
        if not unit then return end
      end
      local rounded=d.functions.ROUND({'s + v.value',unit}, {})
      sql="AGGREGATE(COLLECT_LIST(NAMED_STRUCT('value', "..cast.."))"..over..
        ', '..initial..', (s, v) -> '..rounded..')'
    else
      sql='CASE WHEN COUNT('..amount..')'..over..' = COUNT(*)'..over..
        ' THEN '..initial..' + SUM('..cast..')'..over..' END'
    end
    if not running then sql=d.finite_summary('SUM',sql) end
    return p:carry(base,{{name=target.name,type=target.type,version_id=target.version_id,sql=sql}},nil,order)
  end
  if plan.kind=='queue' or plan.kind=='retain' then
    local value=p:expr(plan.expression,base,n)
    if not value then return end
    local sql
    if plan.kind=='queue' then
      local default=target.type.kind=='character' and
        d.render_literal(string.rep(' ',target.type.length),target.type) or 'NULL'
      local partition=''
      if plan.guard then
        local guard=p:predicate(plan.guard,base,n)
        if not guard then return end
        partition='PARTITION BY ('..guard..') '
      end
      sql='LAG('..value..', '..math.tointeger(plan.depth)..', '..default..') OVER ('..partition..ordered..')'
      if plan.difference then sql='('..value..' - '..sql..')' end
    else
      local guard=p:predicate(plan.guard,base,n)
      local initial=p:expr(plan.initial,base,n)
      if not guard or not initial then return end
      -- Wrap the update in a struct so assigning ordinary missing clears state.
      local latest="LAST_VALUE(CASE WHEN "..guard.." THEN NAMED_STRUCT('value', "..value..
        ") END, TRUE) OVER ("..ordered..frame..')'
      sql="COALESCE("..latest..", NAMED_STRUCT('value', "..initial..")).value"
    end
    return p:carry(base,{{name=target.name,type=target.type,version_id=target.version_id,sql=sql}},nil,order)
  end
end

local bound_keys={'start','stop','increment'}

local function literal_bound(e)
  if e.kind=='literal' and type(e.value)=='number' then return e.value end
  if e.kind=='unary' and (e.operator=='+' or e.operator=='-') then
    local value=literal_bound(e.operand)
    if value then return e.operator=='-' and -value or value end
  end
end

local function do_bound(p,e,key,scope,n)
  local value=literal_bound(e)
  if value and value%1==0 and math.abs(value)<=9007199254740991 and
      (key~='increment' or value~=0) then
    return string.format('%.0fL',value==0 and 0 or value)
  end
  local sql=p:expr(e,scope,n)
  if not sql then return nil end
  local nonzero=key=='increment' and ' AND '..sql..' <> 0' or ''
  return 'CASE WHEN '..sql..' BETWEEN -9007199254740991D AND 9007199254740991D'..
    ' AND '..sql..' = FLOOR('..sql..')'..nonzero..' THEN CAST('..sql..' AS BIGINT)'..
    " ELSE CAST(RAISE_ERROR('Invalid SAS DO "..key.."') AS BIGINT) END"
end

local function do_sequence(bounds, check_exit)
  local first,last,by=table.unpack(bounds)
  local sequence='SEQUENCE('..first..', '..last..', '..by..')'
  if check_exit then
    local next_index=first..' + (('..last..' - '..first..') DIV '..by..' + 1L) * '..by
    sequence='CASE WHEN ABS('..next_index..') <= 9007199254740992L THEN '..sequence..
      " ELSE CAST(RAISE_ERROR('SAS DO index exceeds exact integer range') AS ARRAY<BIGINT>) END"
  end
  return 'CASE WHEN ('..by..' > 0 AND '..first..' <= '..last..') OR ('..
    by..' < 0 AND '..first..' >= '..last..') THEN '..sequence..
    ' ELSE CAST(ARRAY() AS ARRAY<BIGINT>) END'
end

local expr_children={'left','right','operand','test','if_true','if_false','value','low','high'}
local function walk_expression(e, visit)
  if type(e)~='table' then return true end
  if not visit(e) then return false end
  for _,key in ipairs(expr_children) do
    if not walk_expression(e[key],visit) then return false end
  end
  for _,list in ipairs({e.args or {},e.values or {}}) do
    for _,child in ipairs(list) do
      if not walk_expression(child,visit) then return false end
    end
  end
  return true
end

local function repeatable_expression(e)
  if e.kind=='call' then
    local s=e.semantics or {}
    return not (s.volatile or s.side_effect or s.stateful or s.order_sensitive or
      s.queue or s.lag_queue or s.dif_queue or s.nondeterministic) and
      (s.replay_safe==true or (s.pure==true and s.total==true and s.deterministic==true))
  end
  return true
end

-- A single window computes the ordered history for all mutually dependent
-- retained variables. The row struct keeps missing input values in sequence.
-- Each lambda binds one SSA assignment, so later statements see the updated
-- value and earlier reads still reference the preceding observation.
retained_chain=function(p,n,base)
  local d,plan=p.dialect,n.plan
  local runtime=require('sas2pyspark.dialects.spark_runtime')
  local function quoted(name) return quote(d,name) end
  local function ref(key,qualifier) return {identifier={name=key},qualifier=qualifier} end
  local acc,row=p:unique('previous'),p:unique('observation')
  local scope={bindings={},references={}}
  local terms,inputs,initial={}, {}, {}
  local prefix,final={},{}
  for i,key in ipairs(plan.order.keys) do
    local value=p:ref(base,key.version_id,n)
    if not value then return end
    if key.type and key.type.kind=='character' then
      value="RPAD(COALESCE("..value..", ''), "..key.type.length..", ' ')"
    end
    terms[i]=value..(key.descending and ' DESC NULLS LAST' or ' ASC NULLS FIRST')
  end
  for i,id in ipairs(plan.inputs) do
    local value=p:ref(base,id,n)
    if not value then return end
    local key='c'..i
    inputs[i]="'"..key.."', "..value
    scope.references[version(id)]=ref(key,row)
  end
  if #inputs==0 then inputs[1]="'observation', 1" end
  for i,op in ipairs(plan.assignments) do
    local value='NULL'
    if op.seed then
      scope.references[version(op.seed)]=ref('v'..i,acc)
      value=p:ref(base,op.seed,n)
      if not value then return end
    end
    initial[i]="'v"..i.."', "..p:cast(value,op.target.type,n)
  end
  for i,op in ipairs(plan.assignments) do
    if not walk_expression(op.expression,function(e)
      -- Native timestamp intervals use a fixed session zone and a Spark
      -- Column calculation. Validate their operands separately as usual.
      local interval=e.resolved_signature and e.resolved_signature.interval
      if p.ctx.options.spark_temporal_mode=='native' and interval and interval.family=='datetime'
          and (e.function_id=='INTNX' or e.function_id=='INTCK') then
        p.ctx.requires_column_fold=true
        return true
      end
      return repeatable_expression(e) and (e.kind~='call' or not runtime.specs[e.function_id] or runtime.inline_call(e))
    end) then
      return p:err('SPARK-RETAIN-UDF','Move non-repeatable or Python UDF calls outside the RETAIN recurrence',op.expression)
    end
    local sql=p:expr(op.expression,scope,n)
    if not sql then return end
    local name=p:unique('retained_value')
    scope.references[version(op.target.version_id)]=ref(name)
    prefix[i]='ELEMENT_AT(TRANSFORM(ARRAY('..p:cast(sql,op.target.type,n)..'), '..quoted(name)..' -> '
    final[i]="'v"..i.."', "..quoted(name)
  end
  local function struct(parts) return 'NAMED_STRUCT('..table.concat(parts,', ')..')' end
  local window=' OVER (ORDER BY '..table.concat(terms,', ')..' ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)'
  return 'AGGREGATE(COLLECT_LIST('..struct(inputs)..')'..window..', '..struct(initial)..', ('..
    quoted(acc)..', '..quoted(row)..') -> '..table.concat(prefix)..struct(final)..string.rep('), 1)',#prefix)..')'
end

local function independent_loop(loop, outer)
  if loop.guard or loop.condition or loop.order then return false end
  local function safe(expression, forbidden)
    return walk_expression(expression,function(e)
      return repeatable_expression(e) and not (e.version_id and forbidden[version(e.version_id)])
    end)
  end
  for _,key in ipairs(bound_keys) do
    if not safe(loop[key],outer) then return false end
  end
  local forbidden=shallow(outer)
  for _,field in ipairs(loop.fields) do
    forbidden[version(field.initial.version_id)]=true
  end
  for i,op in ipairs(loop.body) do
    if op.skip then return false end
    if op.loop then
      -- The expansion has no scalar exit state to pass to subsequent statements.
      if i~=#loop.body or not independent_loop(op.loop,forbidden) then return false end
    elseif not safe(op.expression or op.guard,forbidden) then return false end
  end
  return true
end

local function expansion(loop,rows,projection)
  if not independent_loop(loop,{}) then return nil end
  local values,steps={},{}
  local function find_site(level)
    steps[#steps+1]={bounds=level}
    -- A variable written by this loop might already hold a prior iteration's
    -- value, even if the enclosing loop assigned it before entering this one.
    for _,f in ipairs(level.fields) do values[lower(f.final.name)]=nil end
    values[lower(level.index.name)]=level.index
    for _,op in ipairs(level.body) do
      if op.loop then return find_site(op.loop) end
      if op.site==rows.site then
        steps[#steps+1]=op
        return true
      elseif op.target then
        steps[#steps+1]=op
        if not op.temporary then values[lower(op.target.name)]=op.target end
      end
    end
  end
  if not find_site(loop) then return nil end
  local requested,snapshot={},{}
  for _,c in ipairs(projection) do requested[version(c.version_id)]=true end
  for _,c in ipairs(rows.columns) do
    if requested[version(c.version_id)] then
      local current=values[lower(c.name)]
      if not current then return nil end
      snapshot[#snapshot+1]={column=c,source=current.version_id}
      requested[version(c.version_id)]=nil
    end
  end
  local needed=shallow(requested)
  local function requires(e)
    if e.version_id then needed[version(e.version_id)]=true end
    return true
  end
  for _,entry in ipairs(snapshot) do needed[version(entry.source)]=true end
  local live,after={},{}
  for i=#steps,1,-1 do
    local op=steps[i]
    after[i]=shallow(needed)
    if op.bounds or op.site or needed[version(op.target.version_id)] then
      live[i]=true
      if op.target then needed[version(op.target.version_id)]=nil end
      walk_expression(op.expression or op.guard,requires)
      if op.bounds then
        needed[version(op.bounds.index.version_id)]=nil
        for _,key in ipairs(bound_keys) do walk_expression(op.bounds[key],requires) end
      end
    end
  end
  return {steps=steps,live=live,after=after,snapshot=snapshot,requested=requested,inputs=needed}
end

M.expansion=expansion

local function expand_rows(p,n,st,plan)
  local d=p.dialect
  local function q(id) return quote(d,id) end
  st=p:prune(st,plan.inputs)
  for i,op in ipairs(plan.steps) do
    if plan.live[i] and op.bounds then
      local loop=op.bounds
      local fields=p:columns_sql(st,q('src'))
      local columns=copy_columns(st.columns)
      local bounds={}
      for j,key in ipairs(bound_keys) do
        local sql=do_bound(p,loop[key],key,st,n)
        if not sql then return nil end
        if literal_bound(loop[key]) then bounds[j]=sql
        else
          local alias=p:unique('do_'..key)
          fields[#fields+1]=sql..' AS '..q(alias)
          columns[#columns+1]={alias=alias}
          bounds[j]=q(alias)
        end
      end
      if #columns>#st.columns then
        st=p:stage('SELECT '..table.concat(fields,', ')..p:from(st),columns)
      end
      local item=p:unique('do_item')
      local alias=p:alias(loop.index.version_id)
      local visible=p:prune(st,plan.after[i])
      fields=p:columns_sql(visible,q('src'))
      columns=copy_columns(visible.columns)
      if plan.after[i][version(loop.index.version_id)] then
        fields[#fields+1]='CAST('..q(item)..' AS DOUBLE) AS '..q(alias)
        columns[#columns+1]={alias=alias,version_id=loop.index.version_id,
          type=loop.index.type,name=loop.index.name}
      end
      if #fields==0 then fields[1]='1' end
      st=p:stage('SELECT '..table.concat(fields,', ')..p:from(st)..
        ' LATERAL VIEW EXPLODE('..do_sequence(bounds,true)..') '..
        q(p:unique('do_rows'))..' AS '..q(item),columns)
    elseif op.site then
      local condition=op.guard and p:predicate(op.guard,st,n)
      if op.guard and not condition then return nil end
      local extras={}
      for _,entry in ipairs(plan.snapshot) do
        local c=entry.column
        extras[#extras+1]={version_id=c.version_id,name=c.name,type=c.type,
          sql=p:ref(st,entry.source,n),node=n}
      end
      return p:carry(st,extras,condition,nil,plan.requested)
    elseif plan.live[i] then
      local sql=p:expr(op.expression,st,n)
      if not sql then return nil end
      st=p:carry(st,{{version_id=op.target.version_id,name=op.target.name,
        type=op.target.type,sql=p:cast(sql,op.target.type,n),node=n}},nil,nil,plan.after[i])
    end
  end
end

-- Follow SSA uses back from one target's OUTPUT events. Opaque operators
-- keep their existing input layout for order, state and adapter contracts.
local function plan_projections(p,events)
  if p.dialect.name~='pyspark' then return end
  local entries={}
  local function visit(n,wanted,pinned)
    local entry=entries[n]
    if entry and entry.pinned then return end
    local changed=not entry or pinned
    entry=entry or {wanted={}}
    entries[n]=entry
    entry.pinned=pinned
    if pinned then p.expansions[n],p.assignments[n]=nil,nil end
    for v in pairs(wanted) do
      if not entry.wanted[v] then entry.wanted[v],changed=true,true end
    end
    if not changed then return end
    local upstream=shallow(entry.wanted)
    local function add(v) if v then upstream[version(v)]=true end end
    local function refs(e)
      walk_expression(e,function(x) add(x.version_id);return true end)
    end
    if n.order then
      for _,key in ipairs(n.order.keys or {}) do
        add(type(key)=='table' and key.version_id or key)
      end
    end
    if not pinned then
      if n.kind=='Emit' then
        refs(n.guard)
      elseif n.kind=='Project' and n.phase=='final_output' then
        for _,c in ipairs(n.columns) do add(c.version_id or c.source_version_id) end
        local child=input(n)
        if child.kind=='LoopRows' and not next(entry.wanted) and
            p.ctx.options and p.ctx.options.spark_loop_strategy=='auto' then
          local direct=expansion(input(child).plan,child,n.columns)
          if direct then
            p.expansions[n]=direct
            visit(input(input(child)),direct.inputs,false)
            return
          end
        end
        p.expansions[n]=nil
      elseif n.kind=='Compute' then
        local keep={}
        p.assignments[n]=keep
        for i=#n.assignments,1,-1 do
          local a=n.assignments[i]
          local v,e=version(a.version_id),a.expression
          local trivial=e and (e.kind=='variable' or
            (e.kind=='literal' and (type(e.value)=='number' or type(e.value)=='boolean' or
              (type(e.value)=='string' and not e.value:find('\0',1,true)))))
          if upstream[v] or not trivial then
            upstream[v]=nil
            keep[i]=true
            refs(e)
          end
        end
      elseif n.kind=='Filter' then
        refs(n.condition or n.predicate)
      elseif n.kind=='Branch' then
        refs(n.test)
      elseif n.kind=='BranchArm' or n.kind=='Scan' or n.kind=='OneRow' then
        -- Row routing and the scan itself preserve their version identities.
      elseif n.kind=='MatchMerge' then
        for _,child in ipairs(n.inputs) do visit(child,{},true) end
        return
      elseif n.kind=='BranchJoin' then
        local left,right=shallow(upstream),shallow(upstream)
        for _,m in ipairs(n.merge_versions or {}) do
          local v=version(m.version_id)
          if upstream[v] then
            left[v],right[v]=nil,nil
            left[version(m.then_version_id or m.then_version)]=true
            right[version(m.else_version_id or m.else_version)]=true
          end
        end
        visit(n.then_input,left,false)
        visit(n.else_input,right,false)
        return
      else
        pinned=true
      end
    end
    if n.input then visit(n.input,upstream,pinned) end
    if n.then_input then visit(n.then_input,upstream,true) end
    if n.else_input then visit(n.else_input,upstream,true) end
    for _,child in ipairs(n.inputs or {}) do visit(child,upstream,pinned) end
  end
  for _,event in ipairs(events) do visit(event,{},false) end
  for n,entry in pairs(entries) do
    if not entry.pinned and n.kind~='Project' and n.kind~='Branch' then
      p.live[n]=entry.wanted
    end
  end
end

local function loop_field(d,alias,key)
  return quote(d,alias)..'.'..quote(d,key)
end

-- Build the per-observation PDV fold once for both Spark emitters.
local function loop_type(typ)
  if typ.semantic_kind=='reference_id' then return 'BIGINT' end
  if typ.semantic_kind=='digest' then return 'BINARY' end
  return typ.kind=='character' and 'STRING' or 'DOUBLE'
end

-- do_rows/do_final pack all fields as doubles. Route reference IDs
-- through the typed fold so values above 2^53 survive every snapshot.
local function double_field(typ)
  return typ.kind=='numeric' and loop_type(typ)=='DOUBLE'
end

-- Replay only the columns the loop reads. The row struct keeps even a
-- completely missing observation in the ordered history.
local function loop_inputs(plan,bindings)
  local ids,seen={},{}
  local function visit(node)
    if type(node)~='table' or seen[node] then return end
    seen[node]=true
    local id=version(node.version_id)
    if id and bindings[id] and not seen[id] then
      seen[id]=true
      ids[#ids+1]=id
    end
    for key,child in pairs(node) do
      if key~='origin' and key~='type' and key~='span' and key~='order' then visit(child) end
    end
  end
  visit(plan)
  table.sort(ids)
  return ids
end

local function counted_loop_expression(p,n,base)
  local d,plan=p.dialect,n.plan
  local runtime=require('sas2pyspark.dialects.spark_runtime')
  local function native(expression)
    return walk_expression(expression,function(e)
      if e.kind~='call' or not runtime.specs[e.function_id] or runtime.inline_call(e) then return true end
      if p.ctx.options and p.ctx.options.spark_fidelity=='idiomatic' and
          p.ctx.options.spark_output_policy~='replace' and
          require('sas2pyspark.transpilers.column_capabilities').column_fold(e) then
        p.ctx.requires_column_fold=true
        return true
      end
      p:err('SPARK-DO-UDF','Python SAS runtime calls inside a counted DO fold require a native Spark expression',e)
      return false
    end)
  end
  local function check_loop(loop,nested)
    if loop.condition then
      if not native(loop.condition) then return false end
    elseif nested then
      for _,key in ipairs(bound_keys) do if not native(loop[key]) then return false end end
    end
    for _,op in ipairs(loop.body) do
      if not native(op.expression) or not native(op.guard) or
          op.loop and not check_loop(op.loop,true) then return false end
    end
    return true
  end
  if not check_loop(plan,false) then return nil end
  local function quoted(name) return quote(d,name) end
  local function ref(key,qualifier)
    return {identifier={name=key},qualifier=qualifier}
  end
  local function field(name,key) return loop_field(d,name,key) end
  local function struct(keys,values)
    local pieces={}
    for i,key in ipairs(keys) do pieces[i]="'"..key.."', "..values[i] end
    return 'NAMED_STRUCT('..table.concat(pieces,', ')..')'
  end
  -- A single-element transform binds an SQL value once inside a lambda.
  local function bind(value,alias,body)
    if body then
      return 'ELEMENT_AT(TRANSFORM(ARRAY('..value..'), '..quoted(alias)..' -> '..body..'), 1)'
    end
  end

  -- Every nested fold uses the same layout. Its output includes the enclosing
  -- iteration's variables and the snapshots collected at each OUTPUT site.
  local keys,snapshot_keys,types,slots,initial={}, {}, {}, {}, {}
  for i,f in ipairs(plan.fields) do
    local key='f'..i
    if p.ctx.options and p.ctx.options.spark_code_style=='clean' then
      key='state_'..lower(f.final.name):gsub('[^a-z0-9_]','_')..'_'..i
    end
    keys[i],snapshot_keys[i]=key,key
    types[i]=key..':'..loop_type(f.final.type)
    slots[lower(f.final.name)]=i
    local sql=p:ref(base,f.initial.version_id,n)
    if not sql then return nil end
    initial[i]=p:cast(sql,f.final.type,n)
  end
  for site=1,plan.output_count do
    local i=#keys+1
    keys[i]='rows'..site
    initial[i]='CAST(ARRAY() AS ARRAY<STRUCT<'..table.concat(types,', ')..'>>)'
  end

  local function fold(loop,incoming,parent_scope)
    local bound_values={}
    local bound_alias=p:unique('do_bounds')
    if not loop.condition then
      for i,key in ipairs(bound_keys) do
        local sql=do_bound(p,loop[key],key,parent_scope,n)
        if not sql then return nil end
        bound_values[i]=sql
      end
    end
    local first,last,by=field(bound_alias,'start'),field(bound_alias,'stop'),field(bound_alias,'increment')
    local acc,item=p:unique('do_state'),p:unique('do_item')
    local index_value=p:unique('do_index')
    local values,seed={},shallow(incoming)
    local scope={bindings=base.bindings,references=shallow(parent_scope.references or {})}
    for i,key in ipairs(keys) do values[i]=field(acc,key) end
    for _,f in ipairs(loop.fields) do
      if not f.index then
        scope.references[f.initial.version_id]=ref(keys[slots[lower(f.final.name)]],acc)
      end
    end
    local index_slot
    if loop.index then
      index_slot=slots[lower(loop.index.name)]
      scope.references[loop.index.version_id]=ref(index_value)
      values[index_slot]=quoted(index_value)
      seed[index_slot]='CAST('..first..' AS DOUBLE)'
    end
    local function finish_iteration(leave)
      local result=shallow(values)
      if index_slot and not leave then
        local next_index=quoted(item)..' + '..by
        result[index_slot]='CASE WHEN ABS('..next_index..') <= 9007199254740992L'..
          ' THEN CAST('..next_index.." AS DOUBLE) ELSE CAST(RAISE_ERROR('SAS DO index exceeds exact integer range') AS DOUBLE) END"
      end
      local state=struct(keys,result)
      if loop.can_leave then return struct({'state','exited'},{state,leave and 'TRUE' or 'FALSE'}) end
      return state
    end
    local function iteration(pos)
      local op=loop.body[pos]
      if not op then return finish_iteration() end
      if op.skip then
        local skipped=op.unmatched and "RAISE_ERROR('SAS SELECT has no matching WHEN and no OTHERWISE')"
          or finish_iteration(op.leave)
        if not op.guard then return skipped end
        local guard=p:predicate(op.guard,scope,n)
        local rest=iteration(pos+1)
        if not guard or not rest then return nil end
        return 'CASE WHEN '..guard..' THEN '..skipped..' ELSE '..rest..' END'
      end
      if op.site then
        local row=struct(snapshot_keys,values)
        local slot=#snapshot_keys+op.site
        local previous=values[slot]
        local appended='CONCAT('..previous..', ARRAY('..row..'))'
        if op.guard then
          local guard=p:predicate(op.guard,scope,n)
          if not guard then return nil end
          appended='CASE WHEN '..guard..' THEN '..appended..' ELSE '..previous..' END'
        end
        values[slot]=appended
        return iteration(pos+1)
      end
      if op.loop then
        local nested=fold(op.loop,values,scope)
        if not nested then return nil end
        local alias=p:unique('do_nested')
        for i,key in ipairs(keys) do values[i]=field(alias,key) end
        for _,f in ipairs(op.loop.fields) do
          local col=f.final
          scope.references[col.version_id]=ref(keys[slots[lower(col.name)]],alias)
        end
        return bind(nested,alias,iteration(pos+1))
      end
      -- Bind independent SSA assignments together. Array writes often update
      -- several columns from the same pre-write values.
      local first=pos
      local pending,columns,expressions={}, {}, {}
      while op and op.expression and
          walk_expression(op.expression,function(e) return not pending[e.version_id] end) do
        local value=p:expr(op.expression,scope,n)
        if not value then return nil end
        columns[#columns+1]='v'..(#expressions+1)
        expressions[#expressions+1]=p:cast(value,op.target.type,n)
        pending[op.target.version_id]=true
        pos=pos+1
        op=loop.body[pos]
      end
      local alias=p:unique('do_value')
      local single=#columns==1
      for i,key in ipairs(columns) do
        local assignment=loop.body[first+i-1]
        scope.references[assignment.target.version_id]=single and ref(alias) or ref(key,alias)
        if not assignment.temporary then
          values[slots[lower(assignment.target.name)]]=single and quoted(alias) or field(alias,key)
        end
      end
      local value=single and expressions[1] or struct(columns,expressions)
      return bind(value,alias,iteration(pos))
    end
    local body=iteration(1)
    if not body then return nil end
    local result
    if loop.condition then
      -- Mirror do_conditional. A completed row skips whole blocks, and the
      -- final check prevents an unterminated loop from returning partial data.
      local checked=p:unique('do_checked')
      local test_scope={bindings=base.bindings,references=shallow(parent_scope.references or {})}
      for _,f in ipairs(loop.fields) do
        test_scope.references[f.final.version_id]=ref(keys[slots[lower(f.final.name)]],checked)
      end
      local predicate=p:predicate(loop.condition,test_scope,n)
      if not predicate then return nil end
      local until_test=loop.test=='until'
      local active=(until_test and 'NOT ' or '')..'COALESCE(('..predicate..'), FALSE)'
      local function pack(value,initial)
        if loop.can_leave and not initial then
          local returned=p:unique('do_returned')
          local again='CASE WHEN '..field(returned,'exited')..' THEN FALSE ELSE '..active..' END'
          return bind(value,returned,bind(field(returned,'state'),checked,
            struct({'state','active'},{quoted(checked),again})))
        end
        return bind(value,checked,struct({'state','active'},{quoted(checked),initial and until_test and 'TRUE' or active}))
      end
      local function block(start,level)
        local group=p:unique('do_group')
        local advance
        if level==1 then advance=bind(field(group,'state'),acc,pack(body))
        else advance=block(quoted(group),level-1) end
        local combine='('..quoted(group)..', '..quoted(p:unique('do_tick'))..') -> CASE WHEN '..
          field(group,'active')..' THEN '..advance..' ELSE '..quoted(group)..' END'
        local finish=level==6 and ', '..quoted(group)..' -> CASE WHEN '..field(group,'active')..
          " THEN RAISE_ERROR('SAS DO loop exceeded 1000000 iterations') ELSE "..field(group,'state')..' END' or ''
        return 'AGGREGATE(SEQUENCE(1, 10), '..start..', '..combine..finish..')'
      end
      result=block(pack(struct(keys,seed),true),6)
    else
      body=bind('CAST('..quoted(item)..' AS DOUBLE)',index_value,body)
      local start,finish=struct(keys,seed),''
      if loop.can_leave then
        -- Keep the exit bit outside the PDV so an inner LEAVE cannot escape
        -- its loop. Preserve the current index and every captured OUTPUT.
        local group=p:unique('do_group')
        start=struct({'state','exited'},{start,'FALSE'})
        body='CASE WHEN '..field(group,'exited')..' THEN '..quoted(group)..' ELSE '..
          bind(field(group,'state'),acc,body)..' END'
        finish=', '..quoted(group)..' -> '..field(group,'state')
        acc=group
      end
      local state='AGGREGATE('..do_sequence({first,last,by})..', '..start..', ('..quoted(acc)..', '..
        quoted(item)..') -> '..body..finish..')'
      result=bind(struct(bound_keys,bound_values),bound_alias,state)
    end
    if loop.guard then
      local guard=p:predicate(loop.guard,parent_scope,n)
      if not guard then return nil end
      -- A skipped loop leaves even the index and pending OUTPUT rows untouched.
      result='CASE WHEN '..guard..' THEN '..result..' ELSE '..struct(keys,incoming)..' END'
    end
    return result
  end
  if not plan.order then return fold(plan,initial,{bindings=base.bindings}),snapshot_keys end
  -- A retained sum is the only state that crosses observation boundaries.
  -- Reinitialize indices, other fields and OUTPUT arrays on every row.
  local previous,row=p:unique('prior_loop'),p:unique('loop_row')
  local scope={bindings=base.bindings,references={}}
  local names,inputs={},{}
  for i,id in ipairs(loop_inputs(plan,base.bindings)) do
    names[i],inputs[i]='c'..i,quoted(base.bindings[id])
    scope.references[id]=ref(names[i],row)
  end
  local seed,reset=shallow(initial),false
  for i,f in ipairs(plan.fields) do
    if f.carry then
      seed[i]=field(previous,keys[i])
      if f.reset then
        reset=true
        local test,value=p:predicate(f.reset.guard,scope,n),p:expr(f.reset.value,scope,n)
        if not test or not value then return end
        seed[i]='CASE WHEN '..test..' THEN '..p:cast(value,f.final.type,n)..' ELSE '..seed[i]..' END'
      end
    else
      local source=scope.references[version(f.initial.version_id)]
      seed[i]=p:cast(field(row,source.identifier.name),f.final.type,n)
    end
  end
  -- A bound can itself read an accumulator. It sees any reset performed
  -- on this observation before the first iteration starts.
  local incoming=reset and p:unique('reset_loop') or previous
  for i,f in ipairs(plan.fields) do
    if f.carry then scope.references[version(f.initial.version_id)]=ref(keys[i],incoming) end
  end
  local order=ordered_keys(p,n,base,plan.order)
  local state
  if reset then
    local values={}
    for i,key in ipairs(keys) do values[i]=field(incoming,key) end
    state=bind(struct(keys,seed),incoming,fold(plan,values,scope))
  else state=fold(plan,seed,scope) end
  if not order or not state then return end
  local rows='COLLECT_LIST('..struct(names,inputs)..') OVER ('..order..
    ' ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)'
  return 'AGGREGATE('..rows..', '..struct(keys,initial)..', ('..quoted(previous)..', '..quoted(row)..
    ') -> '..state..')',snapshot_keys
end

local function counted_loop(p,n,base)
  local d=p.dialect
  if d.name~='pyspark' then return p:err('DIA-DO','Counted DO requires Spark SQL',n) end
  base=p:materialize(base)
  local state,keys=counted_loop_expression(p,n,base)
  if not state then return nil end
  local state_alias=p:unique('do_result')
  local state_select=p:columns_sql(base,quote(d,'src'))
  state_select[#state_select+1]=state..' AS '..quote(d,state_alias)
  local cols=copy_columns(base.columns)
  cols[#cols+1]={alias=state_alias}
  local state_stage=p:stage('SELECT '..table.concat(state_select,', ')..p:from(base),cols)
  local final=p:compact_stage(state_stage)
  for i,f in ipairs(n.plan.fields) do
    final=p:compact_carry(final,f.final,loop_field(d,state_alias,keys[i]))
  end
  final.loop_state={stage=state_stage,alias=state_alias,keys=keys}
  return final
end

render=function(p,n,expected)
  if not n then return p:err('SQL-IR-001','Graph node is missing') end
  if p.active[n] then error('internal invariant: cycle in validated DATA-step IR') end
  -- Set-alignment Projects are contextual: only the enclosing UnionAll may
  -- supply the authoritative output versions for otherwise missing columns.
  if p.memo[n] then return p.memo[n] end
  if n.support_level==3 or n.unsupported==true then
    return p:err('SQL-LEVEL-003',
      'Level-3 DATA-step operation has no semantics-preserving SQL plan',n)
  end
  p.active[n]=true
  local d=p.dialect
  local st
  if n.kind=='OneRow' then
    local aux=p:unique('one_row')
    if d.compact_data_step then
      st={columns={},bindings={},block={from='',where={},values={},computed={}}}
    elseif type(d.one_row_select)~='function' then
      p:err('DIA-ONE-ROW','Dialect must provide one_row_select(alias) for zero-input DATA steps',n)
    else
      local sql=d.one_row_select(quote(d,aux))
      if type(sql)~='string' or sql=='' then
        p:err('DIA-ONE-ROW','Dialect returned no one-row SELECT',n)
      else
        st=p:stage(sql,{{alias=aux,helper=true,name=aux}},nil)
      end
    end
  elseif n.kind=='Values' then
    local columns,rows,aliases,empty={},{},{},{}
    for i,col in ipairs(n.columns) do
      local alias=p:alias(col.version_id)
      columns[i]={name=col.name,version_id=col.version_id,type=col.type,alias=alias}
      aliases[i]=quote(d,alias)
      empty[i]=d.render_null(col.type)..' AS '..aliases[i]
    end
    local artifact=p.ctx.datalines and p.ctx.datalines[n.id]
    local sql
    if artifact then
      sql=datalines_csv.sql_source(artifact,d,columns)
    else
      for i,row in ipairs(n.rows) do
        local values={}
        for j,cell in ipairs(row) do
          values[j]=cell.value~=nil and d.render_literal(cell.value,columns[j].type) or d.render_null(columns[j].type)
        end
        rows[i]='('..table.concat(values,', ')..')'
      end
      sql=#rows==0 and 'SELECT '..table.concat(empty,', ')..' WHERE FALSE' or
        'SELECT * FROM VALUES '..table.concat(rows,', ')..' AS inline_data('..table.concat(aliases,', ')..')'
    end
    st=p:stage(sql,columns,n.order)
  elseif n.kind=='Scan' then
    local source=n.dataset or (n.source and (n.source.name or n.source.dataset))
    local cols=n.columns or n.schema
    if not source or type(cols)~='table' then
      p:err('SQL-SCAN-001','Scan requires resolved dataset and schema',n)
    else
      local relation=table_name(d,source)
      if n.lookups then
        relation=require('sas2pyspark.transpilers.hash_lookup').relation(d,relation,n.lookups,table_name)
      end
      if n.slice or n.count_name then
        local fields='*'
        if n.count_name then
          local counts={}
          for i,name in ipairs(n.count_sources) do
            counts[i]='(SELECT COUNT(*) FROM '..table_name(d,name)..')'
          end
          fields=fields..', CAST('..table.concat(counts,' + ')..' AS DOUBLE) AS '..quote(d,n.count_name)
        end
        relation='(SELECT '..fields..' FROM '..relation
        local slice=n.slice
        if slice then
          if slice.condition then
            local bindings={}
            for _,c in ipairs(cols) do bindings[version(c.version_id)]=c.source_name or c.name end
            local test=p:predicate(slice.condition,{bindings=bindings},n)
            if not test then return end
            relation=relation..' WHERE '..test
          end
          local keys={}
          for i,key in ipairs(slice.keys) do
            local value=d.render_partition_key(quote(d,key.name),key.type)
            keys[i]=value..(key.descending and ' DESC NULLS LAST' or ' ASC NULLS FIRST')
          end
          if #keys>0 then relation=relation..' ORDER BY '..table.concat(keys,', ') end
          if slice.limit then relation=relation..' LIMIT '..slice.limit end
          if slice.offset>0 then relation=relation..' OFFSET '..slice.offset end
        end
        relation=relation..')'
      end
      local f,out,bound={}, {}, {}
      local q=quote(d,'src')
      for _,c in ipairs(cols) do
        local v=version(c.version_id)
        if not v or bound[v] then
          p:err('SQL-SCAN-002','Invalid or duplicate input SSA version',n)
          break
        end
        bound[v]=true
        local a=d.compact_data_step and (c.source_name or c.name) or p:alias(v)
        f[#f+1]=q..'.'..quote(d,c.source_name or c.name)..' AS '..quote(d,a)
        out[#out+1]={version_id=v,name=c.name,type=c.type,alias=a,
          helper=c.helper,is_helper=c.is_helper,compiler_generated=c.compiler_generated,
          internal=c.internal,attributes=c.attributes,generated_by=c.generated_by,
          temporary=c.temporary,automatic=c.automatic}
      end
      if not errors(p.diagnostics) then
        if #f==0 then p:err('SQL-SCAN-003','Scan schema cannot be empty',n)
        elseif d.compact_data_step then
          local bindings,values={},{}
          for _,col in ipairs(out) do
            bindings[col.version_id]=col.alias
            values[col.alias]=quote(d,col.alias)
          end
          st={columns=out,bindings=bindings,order=n.order,
            block={from=' FROM '..relation,where={},values=values,computed={},
              label=p.readable and 'read_'..(source:match('[^.]+$') or source):lower():gsub('[^%w_]+','_'):sub(1,36)}}
        else st=p:stage('SELECT '..table.concat(f,', ')..' FROM '..relation..' '..q,out,n.order) end
      end
    end
  elseif n.kind=='Filter' then
    local base=render(p,input(n))
    if base then
      -- Preserve the filter boundary after assignment evaluation.
      if d.compact_data_step and base.block and next(base.block.computed) then base=p:materialize(base) end
      local cond=p:predicate(n.condition or n.predicate,base,n)
      if cond then
        if cond=='TRUE' then st=base
        elseif d.compact_data_step then st=p:compact_carry(base,nil,nil,'('..cond..')')
        else st=p:carry(base,nil,'('..cond..')') end
      end
    end
  elseif n.kind=='Compute' then
    st=render(p,input(n))
    if st then
      local keep=p.assignments[n]
      for i,a in ipairs(n.assignments or {}) do
        if not keep or keep[i] then
          local expression=a.expression or a.expr
          if not expression then p:err('SQL-COMPUTE-001','Assignment expression absent',n); st=nil;break end
          if d.compact_data_step and p:reads_computed(expression,st) then st=p:materialize(st) end
          local sql=p:expr(expression,st,n)
          if not sql then st=nil;break end
          -- Only independent SSA assignments can share one SELECT.
          if d.compact_data_step then st=p:compact_carry(st,a,sql)
          else st=p:carry(st,{{version_id=a.version_id,type=a.type,name=a.name,sql=sql,node=n}}) end
          if not st then break end
        end
      end
    end
  elseif n.kind=='MatchMerge' then
    st=match_merge(p,n)
  elseif n.kind=='CountedLoop' then
    local base=render(p,input(n))
    if base then st=counted_loop(p,n,base) end
  elseif n.kind=='LoopRows' then
    local base=render(p,input(n))
    if base then
      local state=base.loop_state
      local src=quote(d,'src')
      local fields,cols={},{}
      for _,c in ipairs(state.stage.columns) do
        if c.alias~=state.alias then
          cols[#cols+1]=c
          local alias=quote(d,c.alias)
          fields[#fields+1]=src..'.'..alias..' AS '..alias
        end
      end
      local row=quote(d,p:unique('do_row'))
      for i,col in ipairs(n.columns) do
        local alias=p:alias(col.version_id)
        fields[#fields+1]=row..'.'..quote(d,state.keys[i])..' AS '..quote(d,alias)
        cols[#cols+1]={alias=alias,name=col.name,version_id=col.version_id,type=col.type}
      end
      local rows=src..'.'..quote(d,state.alias)..'.'..quote(d,'rows'..n.site)
      st=p:stage('SELECT '..table.concat(fields,', ')..p:from(state.stage)..
        ' LATERAL VIEW EXPLODE('..rows..') '..quote(d,p:unique('do_rows'))..' AS '..row,cols)
    end
  elseif n.kind=='Project' then
    local child=input(n)
    local direct=p.expansions[n]
    local base
    if direct then
      local source=render(p,input(input(child)))
      if source then base=expand_rows(p,n,source,direct) end
    else base=render(p,child) end
    if base then
      if n.phase=='final_output' then
        -- Output-time KEEP/DROP/RENAME has already been resolved by lowering.
        -- Retain intermediate bindings for an optional Emit guard only;
        -- Emit always performs an explicit final projection.
        local outputs={}
        for _,c in ipairs(n.columns or {}) do
          local v=version(c.version_id or c.source_version_id)
          if not v or not base.bindings[v] then
            p:err('SQL-PROJECT-001',
              'Final projection references unavailable version '..tostring(v),n);break
          end
          if not is_helper(c,p.internals,p.ctx.debug) then
            outputs[#outputs+1]={name=c.name,version_id=v,type=c.type,
              attributes=c.attributes}
          end
        end
        if not errors(p.diagnostics) then
          st=shallow(base);st.output_columns=outputs
        end
      else
        local raw=n.columns or {}
        local identity=d.compact_data_step and n.phase=='set_alignment' and not expected and #raw==#base.columns
        if identity then
          for i,c in ipairs(raw) do
            local e,source=c.expression,base.columns[i]
            if not e or e.kind~='variable' or version(e.version_id)~=source.version_id or
                c.name~=source.name or c.version_id and version(c.version_id)~=source.version_id then
              identity=false;break
            end
          end
        end
        if identity then
          p.memo[n]=base
          p.active[n]=nil
          return base
        end
        local mapped, seen = {}, {}
        local f,values={},{};local q=quote(d,'src')
        for i,c in ipairs(raw) do
          local target=(expected and expected[i]) or
            (n.schema and n.schema[i]) or c
          if expected and (not target or lower(target.name)~=lower(c.name)) then
            p:err('SQL-PROJECT-002','SET alignment column order/name mismatch',n);break
          end
          local v=version(target.version_id or
            (c.expression and c.expression.version_id))
          if not v or seen[v] then
            p:err('SQL-PROJECT-003','SET projection requires unique resolved output versions',n);break
          end
          seen[v]=true
          local sql
          if c.expression then
            if c.expression.kind=='missing' or c.expression.kind=='Missing' then
              sql=p:missing(c.expression,target.type or c.type,n)
            else sql=p:expr(c.expression,base,n) end
          elseif c.source_version_id then
            local vsql=p:ref(base,c.source_version_id,n)
            if vsql then sql=q..'.'..vsql end
          elseif c.version_id then
            local vsql=p:ref(base,c.version_id,n)
            if vsql then sql=q..'.'..vsql end
          else p:err('SQL-PROJECT-004','Projection expression/source missing',n) end
          if not sql then break end
          local alias=p:alias(v)
          f[#f+1]=sql..' AS '..quote(d,alias)
          values[alias]=sql
          mapped[#mapped+1]={version_id=v,alias=alias,name=c.name,type=target.type or c.type}
        end
        if not errors(p.diagnostics) then
          if #f==0 then p:err('SQL-PROJECT-005','Empty relational projection',n)
          elseif expected and base.block and not next(base.block.computed) and n.phase=='set_alignment' then
            local bindings={}
            for _,c in ipairs(mapped) do bindings[c.version_id]=c.alias end
            local block=shallow(base.block)
            block.values=values
            st={columns=mapped,bindings=bindings,order=base.order,block=block}
          else st=p:stage('SELECT '..table.concat(f,', ')..p:from(base),mapped,base.order) end
        end
      end
    end
  elseif n.kind=='UnionAll' then
    local branches={};local target_schema=n.schema or expected
    if type(target_schema)~='table' then
      p:err('SQL-UNION-001','UNION ALL requires a resolved aligned schema',n)
    else
      for i,child in ipairs(n.inputs or {}) do
        local branch=render(p,child,
          child.kind=='Project' and child.phase=='set_alignment' and target_schema or nil)
        if not branch then break end
        branches[#branches+1]=branch
      end
      if #branches>0 and #branches==#(n.inputs or {}) then
        local select_parts={};local out={}
        for j,t in ipairs(target_schema) do
          if not t.version_id then
            p:err('SQL-UNION-002','UNION output needs SSA versions',n);break
          end
          out[j]={version_id=version(t.version_id),name=t.name,type=t.type,
            alias=p:alias(t.version_id)}
        end
        if not errors(p.diagnostics) then
          local direct=d.compact_data_step and not n.alignment
          for _,b in ipairs(branches) do direct=direct and b.block~=nil end
          for i,b in ipairs(branches) do
            local f={}
            for j,t in ipairs(target_schema) do
              local src
              local align=n.alignment and n.alignment[j]
              if align then
                assert(align.version_id==t.version_id,'inconsistent validated UNION alignment')
                local entry=assert(align.sources and align.sources[i],
                  'validated UNION input missing alignment entry')
                if entry.version_id then
                  src=b.bindings[version(entry.version_id)]
                elseif entry.filler then
                  src=nil
                else
                  error('validated UNION alignment lacks source and missing filler')
                end
                if entry.filler then
                  local ms=p:missing(entry.filler,t.type,n)
                  if not ms then break end
                  f[#f+1]=ms..' AS '..quote(d,out[j].alias)
                else
                  if not src then p:err('SQL-UNION-003','UNION source version unavailable',n);break end
                  f[#f+1]=quote(d,'src')..'.'..quote(d,src)..' AS '..quote(d,out[j].alias)
                end
              else
                src=b.bindings[version(t.version_id)]
                if not src then
                  p:err('SQL-UNION-004','Unaligned UNION source for '..tostring(t.name),n);break
                end
                local value=direct and b.block.values[src] or quote(d,'src')..'.'..quote(d,src)
                f[#f+1]=value..' AS '..quote(d,out[j].alias)
              end
            end
            if errors(p.diagnostics) then break end
            select_parts[#select_parts+1]=direct and p:select_block(b.block,f) or
              'SELECT '..table.concat(f,', ')..p:from(b)
          end
          if not errors(p.diagnostics) then
            if direct then
              local bindings={}
              for _,col in ipairs(out) do bindings[col.version_id]=col.alias end
              st={columns=out,bindings=bindings,order=n.order,union_branches=branches,
                union_sql=table.concat(select_parts,'\nUNION ALL\n')}
            else st=p:stage(table.concat(select_parts,'\nUNION ALL\n'),out,n.order) end
          end
        end
      end
    end
  elseif n.kind=='Branch' then
    st=render(p,input(n))
  elseif n.kind=='BranchArm' then
    local branch=input(n)
    if not branch or branch.kind~='Branch' then
      p:err('SQL-BRANCH-001','BranchArm must consume Branch',n)
    else
      local base=render(p,branch)
      if base then
        local pred=p:predicate(branch.test,base,branch)
        if pred then
          -- SQL NULL does not mean SAS true. CASE ensures complementary arms
          -- for all rows, including an SQL NULL produced by expression policy.
          local flag=(n.arm=='then') and '1' or '0'
          if n.arm~='then' and n.arm~='else' then
            p:err('SQL-BRANCH-002','Unknown branch arm',n)
          else
            local condition
            if pred=='TRUE' or pred=='FALSE' then
              condition=((pred=='TRUE')==(flag=='1')) and 'TRUE' or 'FALSE'
            else condition='(CASE WHEN ('..pred..') THEN 1 ELSE 0 END = '..flag..')' end
            st=p:carry(base,nil,condition,nil,p.live[n])
          end
        end
      end
    end
  elseif n.kind=='BranchJoin' then
    local l=render(p,n.then_input)
    local r=render(p,n.else_input)
    if l and r then
      local schemas={};local seen={};local consumed={}
      local needed=p.live[n]
      for _,c in ipairs(l.columns) do
        if c.version_id and r.bindings[c.version_id] and (not needed or needed[c.version_id]) then
          schemas[#schemas+1]={version_id=c.version_id,type=c.type,name=c.name,
            left=c.version_id,right=c.version_id}
          seen[c.version_id]=true
        end
      end
      local merges=n.merge_versions or {}
      if #merges==0 and next(merges)~=nil then
        p:err('SQL-BRANCH-003','BranchJoin merge_versions must be ordered mappings',n)
      else
        for _,m in ipairs(merges) do
          local v=version(m.version_id)
          local lv=version(m.then_version_id or m.then_version)
          local rv=version(m.else_version_id or m.else_version)
          if not needed or not v or needed[v] then
            if not v or not lv or not rv or not l.bindings[lv] or not r.bindings[rv] then
              p:err('SQL-BRANCH-004','Ambiguous or unresolved branch phi mapping',n);break
            end
            if seen[v] then
              p:err('SQL-BRANCH-005','Duplicate branch result SSA version',n);break
            end
            seen[v]=true;consumed[lv]=true;consumed[rv]=true
            schemas[#schemas+1]={version_id=v,left=lv,right=rv,name=m.name,type=m.type}
          end
        end
      end
      if not needed and not errors(p.diagnostics) then
        for _,c in ipairs(l.columns) do
          if c.version_id and not r.bindings[c.version_id] and not consumed[c.version_id] then
            p:err('SQL-BRANCH-006','Unmerged then-arm SSA version '..c.version_id,n);break
          end
        end
        for _,c in ipairs(r.columns) do
          if c.version_id and not l.bindings[c.version_id] and not consumed[c.version_id] then
            p:err('SQL-BRANCH-007','Unmerged else-arm SSA version '..c.version_id,n);break
          end
        end
      end
      if not errors(p.diagnostics) then
        local sels={};local cols={}
        for _,s in ipairs(schemas) do
          cols[#cols+1]={version_id=s.version_id,alias=p:alias(s.version_id),
            name=s.name,type=s.type}
        end
        for idx,branch in ipairs({l,r}) do
          local f={}
          for j,s in ipairs(schemas) do
            local v=idx==1 and s.left or s.right
            f[#f+1]=quote(d,'src')..'.'..quote(d,branch.bindings[v])..
              ' AS '..quote(d,cols[j].alias)
          end
          sels[#sels+1]='SELECT '..(#f==0 and '1' or table.concat(f,', '))..p:from(branch)
        end
        st=p:stage(table.concat(sels,'\nUNION ALL\n'),cols,nil)
      end
    end
  elseif stateful_kinds[n.kind] then
    local base=render(p,input(n))
    if base then
      local spec=n.plan or n.spec or {}
      local order=spec.order or n.order
      assert(type(order)=='table' and type(order.keys)=='table' and #order.keys>0,
        'internal invariant: '..n.kind..' lacks validated observation order keys')
      if (order.guarantee~='derived' and order.guarantee~='verified') or
         order.provenance==nil then
        error('internal invariant: '..n.kind..
          ' requires verified/derived observation order with provenance')
      end
      for _,k in ipairs(order.keys) do
        local id=type(k)=='table' and k.version_id or k
        assert(id and base.bindings[version(id)],
          'internal invariant: '..n.kind..' order key lacks available SSA version '..tostring(id))
      end
      if spec.kind=='running_sum' or spec.kind=='by_prefix' or spec.kind=='queue' or spec.kind=='iteration_number' or spec.kind=='end_of_input' or
          spec.kind=='retained_chain' or spec.kind=='retain' or spec.kind=='retain_sum' or spec.kind=='retain_fold' or
          spec.kind=='retain_min' or spec.kind=='retain_max' then
        st=ordered_state(p,n,base,spec,order)
      elseif (n.kind=='QueueState' or n.kind=='LagQueue') and
        not (spec.queue_sql_safe or spec.sql_equivalent) then
        p:err('SQL-STATE-QUEUE','SAS LAG queue is not certified SQL-window-equivalent',n)
      elseif not d.stateful_items then
        p:err('DIA-STATE-001','Dialect lacks a validated stateful plan renderer for '..n.kind,n)
      else
        local function ref(v) return p:ref(base,v,n) end
        local adapter_ctx={dialect=d,order=order,bindings=base.bindings,
          resolve_version=ref,columns=base.columns,plan=spec,
          emit_expr=function(e) return p:expr(e,base,n) end}
        local ok,items,extra=pcall(d.stateful_items,n,adapter_ctx)
        if not ok then p:err('DIA-STATE-002',tostring(items),n)
        else
          for _,di in ipairs(extra or {}) do p.diagnostics[#p.diagnostics+1]=di end
          if type(items)~='table' or #items==0 then
            p:err('DIA-STATE-003','Stateful plan renderer returned no expressions',n)
          else
            st=base
            for _,item in ipairs(items) do
              if not item.version_id or type(item.sql)~='string' or item.sql=='' then
                p:err('DIA-STATE-004','Invalid stateful expression specification',n);st=nil;break
              end
              st=p:carry(st,{{version_id=item.version_id,sql=item.sql,
                type=item.type,name=item.name,node=n}},nil,order)
              if not st then break end
            end
          end
        end
      end
    end
  elseif n.kind=='Sequence' then
    local base=render(p,input(n))
    if base then
      assert(n.order and n.order.keys and #n.order.keys>0 and
        (n.order.guarantee=='verified' or n.order.guarantee=='derived'),
        'internal invariant: Sequence requires verified observation order')
      st=shallow(base);st.order=n.order
    end
  elseif n.kind=='ExplicitOutput' then
    p:err('SQL-OUTPUT-STATE','ExplicitOutput must lower to independent Emit roots',n)
  else
    p:err('SQL-NODE-001','Unsupported DATA-step IR operator '..tostring(n.kind),n)
  end
  p.active[n]=nil
  if st then st=p:prune(st,p.live[n]) end
  if st then p.memo[n]=st end
  return st
end

local function group_roots(ir)
  local roots={}
  if ir.kind=='IRSubgraph' then
    if ir.source_kind~='data_step' then return nil,'not a DATA-step subgraph' end
    for _,r in ipairs(ir.roots or {}) do roots[#roots+1]=r end
  elseif ir.kind=='IRProgram' then
    for _,g in ipairs(ir.subgraphs or {}) do
      if g.source_kind=='data_step' then
        for _,r in ipairs(g.roots or {}) do roots[#roots+1]=r end
      end
    end
  elseif ir.kind=='Program' then
    for _,r in ipairs(ir.outputs or {}) do roots[#roots+1]=r end
  else return nil,'Expected IRSubgraph, IRProgram or nodes.Program' end
  local groups, ordered={},{}
  for _,r in ipairs(roots) do
    if r.kind~='Emit' and r.kind~='Output' then
      return nil,'DATA step output root must be Emit or Output'
    end
    local target=r.target and (r.target.name or r.target.dataset or r.target.table)
    if type(target)~='string' or target=='' then
      return nil,'output root lacks resolved target name'
    end
    local id=lower(target)
    if not groups[id] then
      groups[id]={name=target,events={}};ordered[#ordered+1]=groups[id]
    end
    groups[id].events[#groups[id].events+1]=r
  end
  return ordered
end
-- A separate CREATE statement may replay common upstream logic. SQL results
-- remain equivalent only when all shared expressions are replay-safe.
-- We deliberately require positive purity metadata for function calls rather
-- than inventing volatility facts about SAS functions.
local function replay_issue(groups)
  local seen={}
  local function visit(n)
    if type(n)~='table' or seen[n] then return nil end
    seen[n]=true
    if n.volatile or n.side_effect or n.nondeterministic or n.non_replayable then
      return 'Non-replayable plan node '..tostring(n.kind)
    end
    if n.kind=='call' or n.kind=='Call' then
      local semantics=n.semantics or {}
      if semantics.volatile or semantics.side_effect or semantics.stateful or
         semantics.order_sensitive or semantics.queue or semantics.lag_queue or
         semantics.dif_queue or semantics.nondeterministic then
        return 'Function call is explicitly stateful, volatile, or order-sensitive'
      end
      local proven=(n.pure==true or semantics.pure==true) and
        (n.total==true or semantics.total==true) and
        (n.deterministic==true or semantics.deterministic==true)
      if not (semantics.replay_safe==true or proven) then
        return 'Function call lacks a certified pure, total and deterministic replay proof'
      end
    end
    local skip={origin=true,span=true,type=true,attributes=true,
      source_span=true,origin_history=true}
    for k,v in pairs(n) do
      if not skip[k] then
        local found=visit(v)
        if found then return found end
      end
    end
    return nil
  end
  for _,group in ipairs(groups) do
    for _,root in ipairs(group.events) do
      local issue=visit(root)
      if issue then return issue end
    end
  end
  return nil
end

local function outputs_from_root(p,root,st)
  local final=st.output_columns
  if not final then
    final={}
    for _,c in ipairs(root.schema or st.columns) do
      local v=version(c.version_id)
      if v and st.bindings[v] and not is_helper(c,p.internals,p.ctx.debug) then
        final[#final+1]={name=c.name,version_id=v,type=c.type,
          attributes=c.attributes}
      end
    end
  end
  if #final==0 then
    return p:err('SQL-OUTPUT-001','Output dataset has no visible columns',root)
  end
  local used={}
  for _,c in ipairs(final) do
    if not c.name or not st.bindings[version(c.version_id)] then
      return p:err('SQL-OUTPUT-002','Unresolved output column version',root)
    end
    local k=lower(name(c.name))
    if used[k] then
      return p:err('SQL-OUTPUT-003','Duplicate output column '..tostring(c.name),root)
    end
    used[k]=true
  end
  return final
end
local function event_select(p,root,base,cols,project)
  -- A SQL table has no durable physical row order. An output-order request
  -- must be implemented by a separate ordered SELECT, not silently presumed
  -- from CTAS or the ordering used inside stateful window expressions.
  local props=type(root.target)=='table' and root.target.properties or nil
  if root.final_order or root.output_order_by or
     (props and (props.final_order or props.order_by)) then
    return p:err('DIA-ORDER-001',
      'Physical output cannot guarantee stored row ordering; use an explicit sequence column',root)
  end
  if base.union_branches and not root.guard then
    local queries={}
    for _,branch in ipairs(base.union_branches) do
      queries[#queries+1]=p:select_block(branch.block,p:block_fields(branch,cols))
    end
    return table.concat(queries,'\nUNION ALL\n')
  end
  if base.block and (not root.guard or not p:reads_computed(root.guard,base)) then
    local condition
    if root.guard then
      condition=p:predicate(root.guard,base,root)
      if not condition then return nil end
      condition='('..condition..')'
    end
    return p:select_block(base.block,p:block_fields(base,cols,project),condition)
  end
  local q=quote(p.dialect,'src')
  local f={}
  for i,c in ipairs(cols) do
    local ref=p:ref(base,c.version_id,root)
    if not ref then return nil end
    local value=q..'.'..ref
    f[i]=project and project(i,c.name,value) or value..' AS '..quote(p.dialect,c.name)
  end
  local query='SELECT '..table.concat(f,', ')..p:from(base)
  if root.guard then
    local sql=p:predicate(root.guard,base,root)
    if not sql then return nil end
    query=query..' WHERE ('..sql..')'
  end
  return query
end
local function storage_statements(p, target, query, cols, sp, projected)
  local d=p.dialect;local qtarget=table_name(d,target)
  local c=p.ctx
  local replacement=c.replace_targets and c.replace_targets[lower(target)]==true
  local function call(method,...)
    local ok,result=pcall(d[method],...)
    if not ok then
      p:err('DIA-OUTPUT-003','Dialect '..method..' failed: '..tostring(result),{span=sp})
      return nil
    end
    if type(result)~='string' or result=='' then
      p:err('DIA-OUTPUT-002','Dialect '..method..' returned no SQL',{span=sp})
      return nil
    end
    return result
  end
  if replacement then
    -- Two distinct SAS DATA steps targeting one dataset overwrite it in
    -- program order. They must NOT be coalesced into one UNION ALL result.
    -- Require a dialect-owned replacement strategy; CREATE alone would fail.
    if type(d.replace_table_as)=='function' then
      local sql=call(projected and 'replace_projected_table_as' or 'replace_table_as',qtarget,query,cols,c)
      return sql and {{target=target,kind='replace',sql=sql,source_span=sp}} or nil
    end
    if type(d.drop_table)=='function' then
      local sql=call('drop_table',qtarget,c)
      if not sql then return nil end
      local saved=c.replace_targets
      c.replace_targets=nil
      local next_statements=storage_statements(p,target,query,cols,sp,projected)
      c.replace_targets=saved
      if not next_statements then return nil end
      local result={{target=target,kind='drop',sql=sql,source_span=sp}}
      for _,stmt in ipairs(next_statements) do result[#result+1]=stmt end
      return result
    end
    p:err('DIA-OUTPUT-REDEFINE',
      'Later DATA step overwrites '..target..'; dialect must provide replace_table_as or drop_table',
      {span=sp})
    return nil
  end
  if d.create_table_as then
    local sql=call(projected and 'create_projected_table_as' or 'create_table_as',qtarget,query,cols,c)
    return sql and {{target=target,kind='ctas',sql=sql,source_span=sp}} or nil
  elseif d.select_into then
    local sql=call('select_into',qtarget,query,cols,c)
    return sql and {{target=target,kind='select_into',sql=sql,source_span=sp}} or nil
  elseif d.create_table and d.insert_select then
    local create=call('create_table',qtarget,cols,c)
    local insert=create and call('insert_select',qtarget,query,cols,c)
    return insert and {
      {target=target,kind='create',sql=create,source_span=sp},
      {target=target,kind='insert',sql=insert,source_span=sp},
    } or nil
  end
  p:err('DIA-OUTPUT-001',
    'Dialect must provide CTAS, SELECT INTO, or CREATE + INSERT strategy',
    {span=sp})
  return nil
end

local function merge_prefix(groups)
  local paths={}
  for _,group in ipairs(groups) do
    if #group.events~=1 then return nil end
    local path={}
    local n=input(group.events[1])
    while n do
      path[#path+1]=n
      if n.kind~='Project' and n.kind~='Compute' and n.kind~='Branch' and
          n.kind~='BranchArm' and n.kind~='Filter' and n.kind~='BranchJoin' then break end
      n=n.input
    end
    paths[#paths+1]=path
  end
  local common={}
  for i,path in ipairs(paths) do
    for _,n in ipairs(path) do
      if i==1 or common[n]==i-1 then common[n]=i end
    end
  end
  local function contains_merge(n,seen)
    if not n or seen[n] then return false end
    if n.kind=='MatchMerge' then return true end
    seen[n]=true
    return contains_merge(n.input,seen) or contains_merge(n.then_input,seen) or
      contains_merge(n.else_input,seen)
  end
  for _,n in ipairs(paths[1]) do
    if common[n]==#groups and contains_merge(n,{}) then return n end
  end
end

local function stage_merge(p,graph,groups)
  local temporary=p.ctx.python_stage_name
  local id=p.ctx.options.spark_stage_run_id
  local prefix=merge_prefix(groups)
  if not prefix then return nil end
  local events={}
  for _,g in ipairs(groups) do events[#events+1]=g.events[1] end
  plan_projections(p,events)
  local st=render(p,prefix)
  if not st then return nil end
  local scope=groups[1].name:match('^(.*%.)') or ''
  local target=temporary or scope..'__sas_stage_'..id..'_'..(p.ctx.stage_step or 1)
  if p.reserved[lower(target)] then
    p:err('SQL-OUTPUT-STAGE-NAME','Run ID produces a staging name already used by the DATA step',graph)
    return nil
  end
  local q=quote(p.dialect,'src')
  local fields=p:columns_sql(st,q)
  local query='SELECT '..(#fields==0 and '1 AS '..quote(p.dialect,'__sas_row') or table.concat(fields,', '))..
    p:from(st)
  if #p.ctes>0 then query='WITH '..table.concat(p.ctes,',\n')..'\n'..query end
  local quoted=table_name(p.dialect,target)
  local relation={table_relation=target,columns=st.columns,bindings=st.bindings}
  if temporary then return {prefix=prefix,relation=relation,query=query,identifier=quoted} end
  local sp=span(graph)
  return {prefix=prefix,relation=relation,
    create={sql=p.dialect.create_staging_table_as(quoted,query),kind='stage_create',source_span=sp},
    cleanup={sql='DROP TABLE '..quoted..';',kind='stage_drop',source_span=sp}}
end

-- Branches can emit different numbers of rows. Keep each guarded loop's
-- snapshots on the shared row until all branches have been evaluated.
local function branch_outputs(graph)
  local source,loops,seen=nil,{},false
  for _,root in ipairs(graph.roots) do
    if root.kind~='Emit' or root.input.kind~='Project' then return end
    local node=root.input.input
    if node.kind=='LoopRows' then
      node=node.input
      if root.guard or not node.plan.guard or node.plan.output_count~=1 then return end
      loops[node]=true
      seen=true
    end
    local prior=node
    while source and prior~=source and (prior.kind=='Compute' or prior.kind=='CountedLoop') do
      prior=prior.input
    end
    if source and prior~=source then return end
    source=node
  end
  if seen then return source,loops end
end

-- A graph is either emitted in full here or left to the SQL emitter.
function M.dataframe(graph, ctx, tables)
  if #graph.roots==0 or #tables==0 or ctx.options.spark_output_policy=='replace' then return end
  local root=graph.roots[1]
  local project=root.input
  if root.kind~='Emit' or project.kind~='Project' or
      project.phase~='final_output' then return end
  local source,outputs,loop_sites=project.input
  local branches
  if #graph.roots>1 and #tables==1 then
    local shared,loops=branch_outputs(graph)
    if shared then source,branches=shared,loops end
  end
  if not branches and (root.guard or #graph.roots>1 or #tables>1) then
    if ctx.options.spark_fidelity~='idiomatic' then return end
    source,outputs=require('sas2pyspark.ir.idiomatic').snapshots(graph,tables)
    if not source then
      local first=project.input
      if first.kind~='LoopRows' then return end
      source,loop_sites=first.input,{}
      local schemas={}
      for _,schema in ipairs(tables) do
        schemas[lower(table.concat(schema.name_parts,'.'))]=schema
      end
      for _,site in ipairs(graph.roots) do
        if site.guard or site.kind~='Emit' or site.input.kind~='Project' or
            site.input.input.kind~='LoopRows' or site.input.input.input~=source then return end
        local schema=schemas[lower(site.target.name)]
        if not schema then return end
        loop_sites[#loop_sites+1]={root=site,schema=schema}
      end
    end
  end
  if ctx.options.spark_fidelity~='idiomatic' and ctx.options.spark_loop_strategy=='auto' and source.kind=='LoopRows' and
      expansion(source.input.plan,source,project.columns) then return end
  local p=planner(ctx,graph,{})
  p.expressions=p.expressions or require('sas2pyspark.transpilers.expressions')
  local d=ctx.dialect
  local clean=ctx.options.spark_code_style=='clean'
  local delta=ctx.options.spark_profile=='minio-delta'
  p.native_names=ctx.options.spark_fidelity=='idiomatic'
  local column_builder=(delta or ctx.options.native_columns) and clean and require('sas2pyspark.transpilers.dataframe_expressions')
  local native_calendar=ctx.temporal_sources and p.native_names and column_builder~=nil
  if native_calendar then ctx=setmetatable({native_temporal=true},{__index=ctx}) end
  local function unit(node)
    if native_calendar then return calendar.kind(node) end
  end
  local function dtype(node)
    local kind=unit(node)
    return kind=='date' and 'date' or kind=='datetime' and calendars.timestamp_type(ctx) or loop_type(node.type):lower()
  end
  local function assigned(value,expr,target)
    if not native_calendar or not value then return value end
    local kind=unit(target)
    if kind and expr.kind=='missing' then return 'F.lit(None).cast("'..dtype(target)..'")' end
    if kind and expr.kind=='literal' and expr.value==0 and not expr.macro_parts then
      return 'F.lit("1960-01-01").cast("'..dtype(target)..'")'
    end
    return calendar.convert(value,unit(expr),kind,ctx)
  end
  local function typed(value,expr,target)
    value=assigned(value,expr,target)
    if unit(target) then return value end
    return '('..value..').cast("'..dtype(target)..'")'
  end
  local windows=p.native_names and column_builder and not branches and not loop_sites and
    require('sas2pyspark.ir.group_windows').plan(source,graph.roots,native_calendar)
  local required=p.native_names and not branches and (windows or not outputs) and
    require('sas2pyspark.ir.idiomatic').required(project,windows)
  local inline_order=root.target.properties and root.target.properties.inline_order
  if inline_order and required then required[inline_order.version_id]=true end
  if windows then
    -- Reserve the natural output label for one version. Never overwrite an
    -- input column, including a privately read tie breaker or renamed field.
    local taken={}
    for _,c in ipairs(windows.scan.columns) do taken[lower(c.source_name or c.name)]=true end
    for _,emit in ipairs(graph.roots) do
      for _,c in ipairs(emit.input.columns) do
        local key=lower(c.name)
        -- Runtime helpers use F.col(target), where dots mean struct access.
        if c.name:match('^[%a_][%w_]*$') and not taken[key] and not p.version_alias[c.version_id] then
          p.version_alias[c.version_id]=c.name
          taken[key]=true
        end
      end
    end
  end
  local unsupported=false
  local lines={}
  local function add(line) lines[#lines+1]=line end
  local function call(name,args)
    return clean and python.call(name,args) or name..'('..table.concat(args,', ')..')'
  end
  local function expression(sql)
    -- Spark 3.5 F.expr cannot bind named SQL parameters.
    if ctx.macro_parameters and sql:find(':sas_',1,true) then unsupported=true end
    if clean then sql=spark_layout.format(sql,true) end
    return python.sql_string(sql,clean)
  end
  local deployment=delta or ctx.options.spark_profile=='minio-hive'
  local current='df'
  local sequence=0
  local function transform(label,rhs)
    sequence=sequence+1
    if ctx.options.spark_fidelity=='idiomatic' then
      current='df'
    elseif deployment then
      current=('df_%s_%s_%d'):format(root.target.name:lower():gsub('[^%w_]', '_'),label,sequence)
    end
    add(current..' = '..rhs)
  end
  local function col(name)
    return 'F.col('..py_literal(quote(d,name))..')'
  end
  local function select(fields,native)
    if native then return transform('projected',call(current..'.select',fields)) end
    local args={}
    for i,field in ipairs(fields) do args[i]=expression(field) end
    transform('projected',call(current..'.selectExpr',args))
  end
  local function with_column(alias,sql,native)
    transform('derived',call(current..'.withColumn',{py_literal(alias),native or call('F.expr',{expression(sql)})}))
  end
  local function flush(state)
    local pending=state.pending
    if not pending then return end
    if #pending==1 then
      with_column(pending[1].alias,pending[1].sql,pending[1].native)
    else
      local entries={}
      for i,item in ipairs(pending) do entries[i]=py_literal(item.alias)..': '..(item.native or 'F.expr('..expression(item.sql)..')') end
      transform('derived',current..'.withColumns({\n    '..table.concat(entries,',\n    ')..',\n})')
    end
    state.pending,state.pending_versions=nil,nil
  end
  local function bind_column(state,column,sql,batch,native)
    local alias=p:alias(column.version_id,column.name)
    if clean and batch then
      state.pending=state.pending or {}
      state.pending_versions=state.pending_versions or {}
      state.pending[#state.pending+1]={alias=alias,sql=sql,native=native}
      state.pending_versions[column.version_id]=true
    else
      with_column(alias,sql,native)
    end
    state.bindings[column.version_id]=alias
  end
  local runtime_calls={ROUND=true,INT=true,SUM=true,MEAN=true,MIN=true,MAX=true,
    COALESCE=true,N=true,NMISS=true,RANGE=true,MDY=true,DATEPART=true,TIMEPART=true}
  for name in pairs(require('sas2pyspark.dialects.spark_numeric').functions) do runtime_calls[name]=true end
  local function runtime_expression(e,state,n)
    if column_builder then
      return column_builder.emit(e,ctx,function(node)
        local alias=state.bindings[version(node.version_id)]
        if alias then return 'F.col('..py_literal(quote(d,alias))..')' end
      end)
    end
    local name=e.function_id
    if not (delta and e.kind=='call' and runtime_calls[name]) then return end
    local args={}
    for i,arg in ipairs(e.args) do
      local sql=p:expr(arg,state,n)
      if not sql then return end
      args[i]=call('F.expr',{expression(sql)})
    end
    if name=='MDY' and ctx.options.yearcutoff then
      args[#args+1]='yearcutoff='..ctx.options.yearcutoff
    end
    return call('SAS.'..name:lower(),args)
  end
  local named_windows={}
  -- Track the window actually used after BY rewrites and liveness pruning.
  -- The SQL and DataFrame attempts can produce different window plans.
  local usage=ctx.window_usage or {}
  local function window_key(column,resolve)
    local expr=resolve(column)
    if not expr then return end
    if column.type and column.type.kind=='character' then
      return 'F.rpad(F.coalesce('..expr..', F.lit("")), '..column.type.length..', " ")'
    end
    return expr
  end
  local function window_keys(keys,depth,resolve)
    local order,partition={},{}
    for i,column in ipairs(keys) do
      local expr=window_key(column,resolve)
      if not expr then return end
      if i<=depth then
        partition[i]=expr
      else
        order[#order+1]=expr..(column.descending and '.desc_nulls_last()' or '.asc_nulls_first()')
      end
    end
    return order,partition
  end
  local function ordered_fold(order,inputs,initial,advance,body)
    add('def '..advance..'(previous, row):\n    '..table.concat(body,'\n'):gsub('\n','\n    '))
    local prefix=call('Window.orderBy',order)..'.rowsBetween(Window.unboundedPreceding, Window.currentRow)'
    local rows=call('F.collect_list',{call('F.struct',inputs)})..'.over('..prefix..')'
    return call('F.aggregate',{rows,call('F.struct',initial),advance})
  end
  -- A retained recurrence replays complete observations in order. Keep a
  -- struct even for all-null rows so collect_list cannot remove a SAS step.
  local function calendar_chain(plan,state,order)
    local refs,initial,inputs,body,result={},{},{},{},{}
    for i,id in ipairs(plan.inputs) do
      local source=state.bindings[version(id)]
      if not source then return end
      inputs[i]=col(source)..'.alias("c'..i..'")'
      refs[version(id)]='row["c'..i..'"]'
    end
    if #inputs==0 then inputs[1]='F.lit(1).alias("observation")' end
    for i,op in ipairs(plan.assignments) do
      local seed=op.seed and state.bindings[version(op.seed)]
      if op.seed and not seed then return end
      if seed then refs[version(op.seed)]='previous["v'..i..'"]' end
      initial[i]=(seed and col(seed) or 'F.lit(None)')..'.cast("'..dtype(op.target)..'").alias("v'..i..'")'
    end
    local function resolve(node) return refs[version(node.version_id)] end
    for i,op in ipairs(plan.assignments) do
      local value=column_builder.emit(op.expression,ctx,resolve)
      if not value then return end
      local name='v'..i
      body[#body+1]=name..' = '..typed(value,op.expression,op.target)
      refs[version(op.target.version_id)]=name
      result[i]=name..'.alias("'..name..'")'
    end
    body[#body+1]='return '..call('F.struct',result)
    local advance='advance_retained_'..(sequence+1)
    return ordered_fold(order,inputs,initial,advance,body)
  end
  local function window_state(n,state)
    local plan=windows and windows.plans[n] or n.plan
    if required and (n.kind=='QueueState' or row_counter(plan)) and not required[plan.target.version_id] then return state end
    local prior=windows and plan.target and windows.aliases[plan.target.version_id]
    if prior then
      state.bindings[plan.target.version_id]=state.bindings[prior]
      return state
    end
    local function resolve(node)
      local alias=state.bindings[version(node.version_id)]
      if alias then return 'F.col('..py_literal(quote(d,alias))..')' end
    end
    local function value(node) return column_builder.emit(node,ctx,resolve) end
    local order,partition=window_keys(plan.order.keys,plan.order.partition_prefix or 0,resolve)
    if not order then return end
    local function assign(target,expr)
      local alias=p:alias(target.version_id,target.name)
      transform('window',call(current..'.withColumn',{py_literal(alias),expr}))
      state.bindings[target.version_id]=alias
    end
    local ordering=table.concat(order,', ')
    -- Boundary tests and running aggregates use the same ordering, but
    -- lag/lead require the unframed spec. Name both only when used.
    local function grouped_window(depth,history)
      local spec=named_windows[depth]
      if not spec then
        local parts={}
        for i=1,depth do
          parts[i]=windows.by.prefix[i].name:lower():gsub('[^%w_]','_')
        end
        local columns=require('sas2pyspark.ir.group_windows').order(windows.by,depth)
        local rest,keys=window_keys(columns,depth,resolve)
        spec={name=p:unique('by_'..table.concat(parts,'_'))}
        add(spec.name..' = '..call(call('Window.partitionBy',keys)..'.orderBy',rest))
        named_windows[depth]=spec
      end
      if not history then return spec.name end
      if not spec.history then
        spec.history=p:unique(spec.name..'_to_date')
        add(spec.history..' = '..spec.name..'.rowsBetween(Window.unboundedPreceding, Window.currentRow)')
      end
      return spec.history
    end
    if plan.kind=='group_first' or plan.kind=='group_min' or plan.kind=='group_max' or
        plan.kind=='group_count' or plan.kind=='group_indicator' or plan.kind=='group_missing' then
      local amount=value(plan.expression)
      if not amount then return end
      local history=grouped_window(#partition,true)
      local agg
      if plan.kind=='group_first' or plan.kind=='group_min' or plan.kind=='group_max' then
        amount=assigned(amount,plan.expression,plan.target)
      end
      if plan.kind=='group_first' then agg='F.first('..amount..', ignorenulls=False)'
      elseif plan.kind=='group_count' then agg='F.count(F.lit(1))'
      elseif plan.kind=='group_missing' then agg='F.count_if('..amount..'.isNull())'
      elseif plan.kind=='group_indicator' then agg='F.sum('..amount..')'
      else
        agg='F.'..plan.kind:sub(7)..'('..amount..(unit(plan.target) and ')' or '.cast("double"))')
      end
      local expr=agg..'.over('..history..')'
      if plan.kind=='group_count' or plan.kind=='group_missing' then expr=expr..'.cast("double")'
      elseif not unit(plan.target) and (plan.kind=='group_min' or plan.kind=='group_max') then expr='SAS.finite('..expr..')' end
      assign(plan.target,expr)
      return state
    end
    if plan.kind=='by_prefix' then
      local keys,flags,aligned={},{},true
      for i,column in ipairs(plan.prefix) do
        if not plan.order.keys[i] or plan.order.keys[i].version_id~=column.version_id then aligned=false end
        keys[i]=window_key(column,resolve)
        if not keys[i] then return end
      end
      for i,flag in ipairs(plan.flags) do
        local partition=table.concat(keys,', ',1,flag.depth)
        local neighbor=flag.direction=='previous' and 'lag' or 'lead'
        if windows and not required[flag.target.version_id] then
          -- The only use of this boundary was a reset absorbed by partitionBy.
        elseif windows and flag.depth<#windows.keys then
          flags[i]='F.'..neighbor..'(F.lit(1)).over('..grouped_window(flag.depth)..').isNull()'
        elseif aligned then
          flags[i]='F.'..neighbor..'(F.lit(1)).over(Window.partitionBy('..partition..').orderBy('..ordering..')).isNull()'
        else
          -- A sequence alone can contain disjoint runs of the same BY key.
          usage.single=usage.single or span(n) or true
          local tuple='F.struct('..partition..')'
          flags[i]='~F.'..neighbor..'('..tuple..').over(Window.orderBy('..ordering..')).eqNullSafe('..tuple..')'
        end
      end
      for i,flag in ipairs(plan.flags) do
        if flags[i] then assign(flag.target,'F.when('..flags[i]..', 1.0).otherwise(0.0)') end
      end
      return state
    end
    local counter=row_counter(plan)
    local strategy=counter and p.native_names and (ctx.options.spark_window_strategy or 'auto') or 'single'
    if #partition==0 and not (plan.kind=='queue' and plan.guard) then
      usage[strategy]=usage[strategy] or span(n) or true
    end
    if plan.kind=='retained_chain' then
      local sql,native
      if native_calendar then native=calendar_chain(plan,state,order)
      else sql=retained_chain(p,n,state) end
      if not (native or sql) then return end
      local alias=p:unique('retained_state')
      with_column(alias,sql,native)
      for i,op in ipairs(plan.assignments) do
        bind_column(state,op.target,nil,true,col(alias)..'["v'..i..'"]')
      end
      flush(state)
      return state
    elseif plan.kind=='queue' then
      local expr=value(plan.expression)
      if not expr then return end
      local default=plan.target.type.kind=='character' and py_literal(string.rep(' ',plan.target.type.length)) or 'None'
      -- Only observations executing this call advance its SAS queue. Partition
      -- by the branch condition so a missing argument still occupies a slot.
      local window='Window'
      if plan.guard then
        local guard=column_builder.predicate(plan.guard,ctx,resolve)
        if not guard then return end
        window=window..'.partitionBy('..guard..')'
      end
      local spec
      if windows and #partition>0 then spec=grouped_window(#partition)
      elseif windows and plan.guard then
        -- Conditional queues advance across BY groups. Give this ordering
        -- its own name so it cannot be mistaken for the group window.
        spec=p:unique('queue_order')
        add(spec..' = '..call(window..'.orderBy',order))
      else spec=window..'.orderBy('..ordering..')' end
      local prior='F.lag('..expr..', '..math.tointeger(plan.depth)..', '..default..').over('..spec..')'
      if plan.difference then
        local kind=unit(plan.expression)
        assign(plan.target,kind and calendar.difference(kind,expr,prior,ctx) or '('..expr..' - '..prior..')')
      else
        assign(plan.target,assigned(prior,plan.expression,plan.target))
      end
      return state
    elseif plan.kind=='end_of_input' then
      assign(plan.target,'F.lead(F.lit(1)).over(Window.orderBy('..ordering..')).isNull().cast("double")')
      return state
    elseif counter then
      if #partition==0 and strategy~='single' then
        local alias=p:alias(plan.target.version_id,plan.target.name)
        local args={current,py_literal(alias),'['..ordering..']','strategy='..py_literal(strategy)}
        transform('numbered',call('SAS.with_row_counter',args))
        state.bindings[plan.target.version_id]=alias
      else
        local window=#partition>0 and call('Window.partitionBy',partition) or 'Window'
        assign(plan.target,'F.count(F.lit(1)).over('..window..'.orderBy('..ordering..
          ').rowsBetween(Window.unboundedPreceding, Window.currentRow)).cast("double")')
      end
      return state
    elseif p.native_names and plan.kind=='retain' then
      local guard=column_builder.predicate(plan.guard,ctx,resolve)
      local initial=assigned(value(plan.initial),plan.initial,plan.target)
      local updated=assigned(value(plan.expression),plan.expression,plan.target)
      if not guard or not initial or not updated then return end
      local window=#partition>0 and 'Window.partitionBy('..table.concat(partition,', ')..')' or 'Window'
      -- Ignore absent updates while preserving an update to a missing value.
      local latest='F.last(F.when('..guard..', F.struct(('..updated..').alias("value"))), ignorenulls=True)'..
        '.over('..window..'.orderBy('..ordering..').rowsBetween(Window.unboundedPreceding, Window.currentRow))'
      assign(plan.target,'F.coalesce('..latest..', F.struct(('..initial..').alias("value")))["value"]')
      return state
    elseif plan.kind=='running_sum' or plan.kind=='retain_sum' or plan.kind=='retain_fold' or
        plan.kind=='retain_min' or plan.kind=='retain_max' then
      local sum=plan.kind=='running_sum'
      local initial=sum and 'F.lit('..tostring(plan.initial)..')' or value(plan.initial)
      local amount=value(plan.expression)
      if not initial or not amount then return end
      local kind=unit(plan.target)
      local extreme=plan.kind=='retain_min' or plan.kind=='retain_max'
      if native_calendar then
        initial=assigned(initial,sum and {kind='literal',value=plan.initial} or plan.initial,plan.target)
        amount=assigned(amount,plan.expression,extreme and plan.target or nil)
      end
      if plan.group_seed then
        local seed=value(plan.group_seed)
        if not seed then return end
        if sum then seed='F.coalesce('..seed..', F.lit("1960-01-01").cast("'..dtype(plan.target)..'"))' end
        initial='F.first('..seed..', ignorenulls=False).over('..grouped_window(#partition,true)..')'
      end
      local alias=p:alias(plan.target.version_id,plan.target.name)
      local args={current,py_literal(alias),amount,'['..ordering..']',initial}
      if #partition>0 then args[#args+1]='partition_by=['..table.concat(partition,', ')..']' end
      if plan.reset then
        local guard=column_builder.predicate(plan.reset.guard,ctx,resolve)
        local seed=assigned(value(plan.reset.value),plan.reset.value,plan.target)
        if not guard or not seed then return end
        args[#args+1]='reset='..guard
        args[#args+1]='reset_value='..seed
        args[#args+1]='seed_name='..py_literal(p:unique('reset_seed'))
        args[#args+1]='segment_name='..py_literal(p:unique('reset_segment'))
        if sum and kind then args[#args+1]='zero_value=F.lit("1960-01-01").cast("'..dtype(plan.target)..'")' end
      end
      if plan.kind=='running_sum' then args[#args+1]='missing_as_zero=True' end
      if extreme then args[#args+1]='extreme='..py_literal(plan.kind:sub(8)) end
      if plan.kind=='retain_fold' then
        local unit=value(plan.round_unit_expr)
        if not unit then return end
        if kind then
          -- ROUND applies to the SAS value itself, rather than just its
          -- increment. Isolate this numeric operation inside the typed fold.
          local step='SAS.round('..calendar.convert('total',kind,nil)..' + delta, '..unit..')'
          args[#args+1]='round_step=lambda total, delta: '..calendar.convert(step,nil,kind,ctx)
        else args[#args+1]='rounding='..unit end
      elseif kind and not extreme then
        args[#args+1]='shift='..calendar.shifter(kind,ctx)
      end
      transform('accumulated',call(kind and 'SAS.with_calendar_state' or 'SAS.with_running_state',args))
      state.bindings[plan.target.version_id]=alias
      return state
    end
  end
  -- A counted DO with one final OUTPUT and no loop-carried reads needs
  -- only its indices. Project typed assignments after exploding those
  -- indices, avoiding a growing array of complete snapshots per input.
  local function calendar_rows(plan,rows,state)
    if not native_calendar or ctx.options.spark_loop_strategy=='fold' then return end
    local kind=unit(plan.index)
    local temporal=kind
    for _,entry in ipairs(plan.fields) do temporal=temporal or unit(entry.final) end
    if not temporal then return end
    local direct=expansion(plan,rows,rows.columns)
    if not direct then return end
    local refs,assignments,bounds={},{},{}
    local function resolve(node)
      local id=version(node.version_id)
      local alias=refs[id] or state.bindings[id]
      if alias then return col(alias) end
    end
    for i,key in ipairs(bound_keys) do
      bounds[i]=assigned(column_builder.emit(plan[key],ctx,resolve),plan[key],i<3 and plan.index or nil)
      if not bounds[i] then return end
    end
    local index=p:alias(plan.index.version_id,plan.index.name)
    refs[version(plan.index.version_id)]=index
    for i=2,#direct.steps-1 do
      local op=direct.steps[i]
      if direct.live[i] then
        local value=column_builder.emit(op.expression,ctx,resolve)
        if not value then return end
        local alias=p:alias(op.target.version_id,op.target.name)
        refs[version(op.target.version_id)]=alias
        assignments[#assignments+1]={alias=alias,value=typed(value,op.expression,op.target)}
      end
    end
    local item,start=index,bounds[1]
    if kind then
      -- Use offsets just as in do_calendar_fold. Datetime differences
      -- and additions follow the local clock even across DST changes.
      item=p:unique('do_offset')
      bounds[1],bounds[2]='F.lit(0.0)',calendar.difference(kind,bounds[2],start,ctx)
    end
    with_column(item,nil,call('F.explode',{call('SAS.do_sequence',bounds)}))
    if kind then with_column(index,nil,calendar.shift(kind,start,col(item),ctx)) end
    for _,a in ipairs(assignments) do with_column(a.alias,nil,a.value) end
    for _,entry in ipairs(direct.snapshot) do
      state.bindings[entry.column.version_id]=refs[version(entry.source)]
    end
    return state
  end
  -- Keep repeated loop indices distinct within this DATA step.
  local loop_names={}
  local function loop_name(stem) return python.private_name(loop_names,stem) end
  local function advance_name(plan)
    local label=plan.index and plan.index.name or plan.test..'_loop'
    return loop_name('advance_'..label)
  end
  local function loop_value(names,op)
    return python.private_name(names,(op.temporary and 'temp_' or 'next_')..op.target.name)
  end
  local function counted_rows(loop,rows,state)
    local plan=loop.plan
    if not column_builder or plan.guard or plan.condition or plan.order or #plan.body==0 then return end
    if rows then
      local output=plan.body[#plan.body]
      if plan.output_count~=1 or output.site~=rows.site or output.guard then return end
      if calendar_rows(plan,rows,state) then return state end
    elseif not p.native_names or plan.output_count~=0 then return end
    local refs,values,keys,initial,slots={},{},{},{},{}
    local slot_names,locals={},{}
    local item=p.native_names and python.private_name(locals,'current_'..plan.index.name) or 'item'
    local index
    local function resolve(node)
      local id=version(node.version_id)
      if refs[id] then return refs[id] end
      local alias=state.bindings[id]
      if alias then return 'F.col('..py_literal(quote(d,alias))..')' end
    end
    local start=assigned(column_builder.emit(plan.start,ctx,resolve),plan.start)
    local stop=assigned(column_builder.emit(plan.stop,ctx,resolve),plan.stop)
    local increment=assigned(column_builder.emit(plan.increment,ctx,resolve),plan.increment)
    if not start or not stop or not increment then return end
    for i,entry in ipairs(plan.fields) do
      if not double_field(entry.final.type) or unit(entry.final) then return end
      local alias=resolve(entry.initial)
      if not alias then return end
      local key=p.native_names and python.private_name(slot_names,'slot_'..entry.final.name)
        or lower(entry.final.name):gsub('[^a-z0-9_]','_')..'_'..i
      keys[i],slots[lower(entry.final.name)]=key,i
      initial[i]=py_literal(key)..': '..alias
      values[i]='state['..py_literal(key)..']'
      if entry.index then
        index=key
        values[i]=item
      else
        refs[version(entry.initial.version_id)]=values[i]
      end
    end
    if not index or rows and #rows.columns~=#keys then return end
    if rows and p.native_names and ctx.options.spark_loop_strategy~='fold' and #keys==1 and #plan.body==1 then
      local target=rows.columns[1]
      local name=p:alias(target.version_id,target.name)
      local indices=call('SAS.do_sequence',{start,stop,increment})
      transform('expanded',call(current..'.withColumn',{py_literal(name),call('F.explode',{indices})}))
      state.bindings[target.version_id]=name
      return state
    end
    refs[version(plan.index.version_id)]=item
    local body={}
    for i=1,#plan.body-(rows and 1 or 0) do
      local op=plan.body[i]
      if not op.target or not op.expression or not double_field(op.target.type) or unit(op.target) then return end
      local expr=assigned(column_builder.emit(op.expression,ctx,resolve),op.expression,op.target)
      if not expr then return end
      local name=p.native_names and loop_value(locals,op)
        or 'next_'..lower(op.target.name):gsub('[^a-z0-9_]','_')..'_'..i
      body[#body+1]=name..' = ('..expr..').cast("double")'
      refs[version(op.target.version_id)]=name
      if not op.temporary then
        local slot=slots[lower(op.target.name)]
        if not slot then return end
        values[slot]=name
      end
    end
    local entries={}
    for j,key in ipairs(keys) do entries[j]=py_literal(key)..': '..values[j] end
    local advance=p.native_names and advance_name(plan) or 'advance_'..tostring(sequence+1)
    body[#body+1]='return {'..table.concat(entries,', ')..'}'
    add('def '..advance..'(state, '..item..'):\n    '..table.concat(body,'\n'):gsub('\n','\n    '))
    local args={'start='..start,'stop='..stop,'increment='..increment,
      'initial={\n    '..table.concat(initial,',\n    ')..',\n}', 'advance='..advance,'index='..py_literal(index)}
    if not rows then
      local result=p:unique('do_result')
      transform('loop',call(current..'.withColumn',{py_literal(result),call('SAS.do_final',args)}))
      for j,entry in ipairs(plan.fields) do
        bind_column(state,entry.final,nil,true,col(result)..'['..py_literal(keys[j])..']')
      end
      return state
    end
    local snapshot=p:unique('output_row')
    transform('expanded',call(current..'.withColumn',{py_literal(snapshot),call('F.explode',{call('SAS.do_rows',args)})}))
    for j,field in ipairs(rows.columns) do
      bind_column(state,field,loop_field(d,snapshot,keys[j]),true,
        p.native_names and col(snapshot)..'['..py_literal(keys[j])..']')
    end
    return state
  end
  local function dataframe_fold(loop,state)
    if not p.native_names or not column_builder then return end
    local plan=loop.plan
    local keys,slots,initial,schema={},{},{},{}
    local function lookup(node)
      local name=state.bindings[version(node.version_id)]
      if name then return col(name) end
    end
    local function field(value,key) return value..'['..py_literal(key)..']' end
    -- Slot names must work both in Spark DDL and in withField(). The
    -- prefix separates user fields (even "site" and "snapshots") from
    -- bookkeeping fields and avoids SQL keywords and numeric identifiers.
    local slot_names={}
    for i,entry in ipairs(plan.fields) do
      local key=python.private_name(slot_names,'slot_'..entry.final.name)
      local value=lookup(entry.initial)
      if not value then return end
      keys[i],slots[lower(entry.final.name)]=key,key
      initial[i]=typed(value,entry.initial,entry.final)..'.alias('..py_literal(key)..')'
      schema[i]=key..':'..dtype(entry.final)
    end
    if plan.output_count>0 then
      initial[#initial+1]='F.array().cast("array<struct<site:int,'..table.concat(schema,',')..'>>").alias("snapshots")'
    end

    -- A nested callback can close over an outer index or intermediate
    -- expression. Share names across the nesting tree, not unrelated folds.
    local locals={}
    local function fold(body_plan,seed,parent,definitions,name)
      local args={}
      local key
      local index_unit=unit(body_plan.index)
      if not body_plan.condition then
        for i,bound in ipairs(bound_keys) do
          args[i]=assigned(column_builder.emit(body_plan[bound],ctx,parent),body_plan[bound],i<3 and body_plan.index or nil)
          if not args[i] then return end
        end
        if index_unit then args[2]=calendar.difference(index_unit,args[2],args[1],ctx) end
        key=slots[lower(body_plan.index.name)]
        if not key then return end
      end
      local old=python.private_name(locals,'state')
      local item=key and python.private_name(locals,'current_'..body_plan.index.name)
      local body,refs,skips={'updated = '..old},{},{}
      local function returned(leave)
        if not body_plan.can_leave then return 'updated' end
        return 'F.struct(updated.alias("state"), F.lit('..(leave and 'True' or 'False')..').alias("exited"))'
      end
      local unconditional_leave
      local function resolve(node) return refs[version(node.version_id)] or parent(node) end
      for _,entry in ipairs(body_plan.fields) do
        local slot=slots[lower(entry.final.name)]
        if not slot then return end
        if not entry.index then refs[version(entry.initial.version_id)]=field(old,slot) end
      end
      if key then refs[version(body_plan.index.version_id)]=item end
      for _,op in ipairs(body_plan.body) do
        if op.skip then
          if not op.guard then unconditional_leave=op.leave;break end
          local guard=column_builder.predicate(op.guard,ctx,resolve)
          if not guard then return end
          local skipped=python.private_name(locals,op.leave and 'leave_if' or op.unmatched and 'unmatched_if' or 'continue_if')
          local value=op.unmatched and 'F.raise_error(F.lit("SAS SELECT has no matching WHEN and no OTHERWISE"))'
            or returned(op.leave)
          body[#body+1]=skipped..' = F.when('..guard..', '..value..')'
          skips[#skips+1]=skipped
        elseif op.site then
          -- Bind the state once. Reusing the full update expression for
          -- every field in OUTPUT can exhaust Spark's planner heap.
          local fields={'F.lit('..op.site..').alias("site")'}
          for j,slot in ipairs(keys) do fields[j+1]=field('snapshot',slot)..'.alias('..py_literal(slot)..')' end
          local rows=field('snapshot','snapshots')
          local append='F.concat('..rows..', F.array('..call('F.struct',fields)..'))'
          if op.guard then
            local test=column_builder.predicate(op.guard,ctx,resolve)
            if not test then return end
            append='F.when('..test..', '..append..').otherwise('..rows..')'
          end
          body[#body+1]='updated = F.transform(F.array(updated), lambda snapshot: snapshot.withField("snapshots", '..append..'))[0]'
        elseif op.loop then
          local nested_name=advance_name(op.loop)
          local value=fold(op.loop,'updated',resolve,body,nested_name)
          if not value then return end
          local nested=loop_name(nested_name..'_result')
          body[#body+1]=nested..' = '..value
          body[#body+1]='updated = '..nested
          for _,entry in ipairs(op.loop.fields) do
            refs[version(entry.final.version_id)]=field(nested,slots[lower(entry.final.name)])
          end
        else
          local value=column_builder.emit(op.expression,ctx,resolve)
          if not value then return end
          local variable=loop_value(locals,op)
          refs[version(op.target.version_id)]=variable
          body[#body+1]=variable..' = '..typed(value,op.expression,op.target)
          if not op.temporary then
            local slot=slots[lower(op.target.name)]
            if not slot then return end
            body[#body+1]='updated = updated.withField('..py_literal(slot)..', '..variable..')'
          end
        end
      end
      if body_plan.can_leave then body[#body+1]='updated = '..returned(unconditional_leave) end
      for i=#skips,1,-1 do body[#body+1]='updated = '..skips[i]..'.otherwise(updated)' end
      body[#body+1]='return updated'
      definitions[#definitions+1]='def '..name..'('..old..(key and ', '..item or '')..'):\n    '..table.concat(body,'\n'):gsub('\n','\n    ')
      local result
      if body_plan.condition then
        local boundary={}
        for _,entry in ipairs(body_plan.fields) do
          boundary[version(entry.final.version_id)]=field(old,slots[lower(entry.final.name)])
        end
        local predicate=column_builder.predicate(body_plan.condition,ctx,function(node)
          return boundary[version(node.version_id)] or parent(node)
        end)
        if not predicate then return end
        local check=loop_name(name..'_condition')
        definitions[#definitions+1]='def '..check..'('..old..'):\n    return '..predicate:gsub('\n','\n    ')
        result=call('SAS.do_conditional',{seed,name,check,'until='..(body_plan.test=='until' and 'True' or 'False'),
          body_plan.can_leave and 'can_leave=True' or nil})
      else
        args[4],args[5],args[6]=seed,name,py_literal(key)
        if body_plan.can_leave then args[7]='can_leave=True' end
        if index_unit then args[#args+1]='shift='..calendar.shifter(index_unit,ctx) end
        result=call(index_unit and 'SAS.do_calendar_fold' or 'SAS.do_fold',args)
      end
      if body_plan.guard then
        local test=column_builder.predicate(body_plan.guard,ctx,parent)
        if not test then return end
        result=call('F.when',{test,result})..'.otherwise('..seed..')'
      end
      return result
    end
    local definitions,seed,resolve={},initial,lookup
    local order,inputs
    if plan.order then
      order=window_keys(plan.order.keys,0,lookup)
      if not order then return end
      local refs={}
      inputs,seed={},shallow(initial)
      for i,id in ipairs(loop_inputs(plan,state.bindings)) do
        inputs[i]=col(state.bindings[id])..'.alias("c'..i..'")'
        refs[id]='row["c'..i..'"]'
      end
      resolve=function(node) return refs[version(node.version_id)] end
      for i,entry in ipairs(plan.fields) do
        local value=resolve(entry.initial)
        if entry.carry then
          value=field('previous',keys[i])
          if entry.reset then
            local test=column_builder.predicate(entry.reset.guard,ctx,resolve)
            local reset=column_builder.emit(entry.reset.value,ctx,resolve)
            if not test or not reset then return end
            value='F.when('..test..', '..typed(reset,entry.reset.value,entry.final)..').otherwise('..value..')'
          end
          refs[version(entry.initial.version_id)]=value
        end
        seed[i]=typed(value,entry.initial,entry.final)..'.alias('..py_literal(keys[i])..')'
      end
    end
    local value=fold(plan,call('F.struct',seed),resolve,definitions,advance_name(plan))
    if not value then return end
    if plan.order then
      definitions[#definitions+1]='return '..value
      value=ordered_fold(order,inputs,initial,loop_name('advance_row'),definitions)
    else
      for _,definition in ipairs(definitions) do add(definition) end
    end
    local result=p:unique('do_result')
    transform('loop',call(current..'.withColumn',{py_literal(result),value}))
    return result,keys
  end
  local function loop_rows(frame,result,site,name)
    local snapshots=col(result)..'["snapshots"]'
    local test=type(site)=='table' and 'row["site"].isin('..table.concat(site,', ')..')' or 'row["site"] == '..site
    local rows=call('F.filter',{snapshots,'lambda row: '..test})
    return call(frame..'.withColumn',{py_literal(name),call('F.explode',{rows})})
  end
  local function aligned_scans(n)
    local names,projection,bindings={},{},{}
    for i,child in ipairs(n.inputs) do
      local scan=child.input
      if child.kind~='Project' or child.phase~='set_alignment' or not scan or scan.kind~='Scan' or scan.slice or scan.count_name or
          #child.columns~=#n.schema then return end
      local versions={}
      for _,source in ipairs(scan.columns) do versions[source.version_id]=source.source_name or source.name end
      for j,col in ipairs(child.columns) do
        local e=col.expression
        local physical=e.kind=='variable' and versions[e.version_id]
        if not physical then return end
        local id=n.schema[j].version_id
        local alias=p:alias(id)
        local field=quote(d,physical)..' AS '..quote(d,alias)
        if i>1 and field~=projection[j] then return end
        projection[j],bindings[id]=field,alias
      end
      names[i]=py_literal(table_name(d,scan.dataset))
    end
    return names,projection,bindings
  end
  local native_inputs={}
  local function input_values(frame,n,bindings)
    if not native_calendar then return frame end
    local fields={}
    for _,field in ipairs(n.columns) do
      local name=bindings[field.version_id]
      if name and unit(field) then fields[name]=unit(field) end
    end
    return calendars.adapt(frame,fields,false,calendars.ntz(ctx))
  end
  local function relation(n,expected)
    if p.native_names and n.kind=='ReferenceId' then
      local state=relation(n.input)
      if not state then return end
      flush(state)
      local alias=p:alias(n.target.version_id,'reference_id')
      local frame=call(current..'.withColumn',{py_literal(alias),python.reference_id})
      if ctx.options.spark_lazy_work or #graph.roots>1 then
        frame=frame..'.localCheckpoint(eager=True)'
      end
      transform('numbered',frame)
      state.bindings[n.target.version_id]=alias
      return state
    elseif p.native_names and n.kind=='MatchMerge' then
      local refs,fields,bindings={},{},{}
      local merge=require('sas2pyspark.transpilers.idiomatic').merge
      if not merge(n,ctx,lines,refs) then return end
      local function project(c)
        local name=p:alias(c.version_id,c.name)
        fields[#fields+1]=refs[c.version_id]..'.alias('..py_literal(name)..')'
        bindings[c.version_id]=name
      end
      for _,field in ipairs(n.plan.fields) do
        project(field.target)
        if field.read_segment then project(field.read_segment) end
      end
      for i=1,2 do
        local flag=n.plan.markers and n.plan.markers[i]
        if flag then project(flag) end
      end
      if n.plan.sequential and n.plan.sequential.position then project(n.plan.sequential.position) end
      transform('merge',call('rows.select',fields))
      return {bindings=bindings}
    elseif n.kind=='Scan' then
      local options={}
      if n.slice and n.slice.condition and not column_builder then
        local refs={}
        for _,c in ipairs(n.columns) do refs[version(c.version_id)]=c.source_name or c.name end
        local sql=p:predicate(n.slice.condition,{bindings=refs},n)
        if not sql then return end
        options.predicate='F.expr('..expression(sql)..')'
      end
      local frame=python.scan(ctx,n,table_name(d,n.dataset),options)
      if not frame then return end
      transform('source',frame)
      local fields,bindings={},{}
      for i,c in ipairs(n.columns) do
        local physical=c.source_name or c.name
        if ctx.options.spark_native_inputs then native_inputs[c.version_id]=true end
        local alias=clean and physical or p:alias(c.version_id)
        fields[i]=p.native_names and col(physical) or clean and quote(d,physical) or quote(d,physical)..' AS '..quote(d,alias)
        bindings[c.version_id]=alias
      end
      if not (clean and ctx.options.spark_native_inputs and n.full_width) then select(fields,p.native_names) end
      return {bindings=bindings}
    elseif n.kind=='Values' and ctx.datalines and ctx.datalines[n.id] then
      local artifact=ctx.datalines[n.id]
      local options={'header="true"'}
      for _,entry in ipairs(datalines_csv.options) do
        options[#options+1]=entry[1]..'='..py_literal(entry[2])
      end
      local reader='spark.read.schema('..py_literal(artifact.schema)..')'
      local bindings={}
      for i,c in ipairs(n.columns) do bindings[c.version_id]=artifact.names[i] end
      local frame=call(reader..'.options',options)..'.csv('..py_literal(artifact.path)..')'
      transform('csv',input_values(frame,n,bindings))
      return {bindings=bindings}
    elseif n.kind=='Values' and (deployment or p.native_names) then
      local fields,bindings,rows={},{},{}
      for _,c in ipairs(n.columns) do
        if not required or required[c.version_id] then
          fields[#fields+1]=quote(d,c.name)..(c.type.kind=='character' and ' STRING' or ' DOUBLE')
          bindings[c.version_id]=c.name
        end
      end
      for i,row in ipairs(n.rows) do
        local cells={}
        for j,cell in ipairs(row) do
          if bindings[n.columns[j].version_id] then
            local value=cell.value
            if type(value)=='number' then
              local number=('%.17g'):format(value)
              cells[#cells+1]=number:find('[.eE]') and number or number..'.0'
            else
              cells[#cells+1]=value==nil and 'None' or py_literal(value)
            end
          end
        end
        rows[i]='    ('..table.concat(cells,', ')..(#cells==1 and ',' or '')..')'
      end
      local frame=call('spark.createDataFrame',{#rows==0 and '[]' or '[\n'..table.concat(rows,',\n')..',\n]',
        'schema='..py_literal(table.concat(fields,', '))})
      transform('rows',input_values(frame,n,bindings))
      return {bindings=bindings}
    elseif n.kind=='OneRow' then
      transform('seed','spark.range(1)')
      return {bindings={}}
    elseif n.kind=='CountedLoop' or n.kind=='LoopRows' then
      local snapshots=n.kind=='LoopRows'
      local loop=snapshots and n.input or n
      local state=relation(loop.input)
      if not state then return end
      flush(state)
      if counted_rows(loop,snapshots and n or nil,state) then return state end
      if loop.plan.order then usage.single=usage.single or span(loop) or true end
      local folded,fields=dataframe_fold(loop,state)
      if folded then
        if branches and branches[loop] then
          branches[loop]={array=col(folded)..'["snapshots"]',keys=fields}
        end
        if snapshots then
          local row=p:unique('do_row')
          transform('expanded',loop_rows(current,folded,n.site,row))
          for i,c in ipairs(n.columns) do
            bind_column(state,c,nil,true,col(row)..'['..py_literal(fields[i])..']')
          end
        else
          for i,entry in ipairs(loop.plan.fields) do
            bind_column(state,entry.final,nil,true,col(folded)..'['..py_literal(fields[i])..']')
          end
        end
        return state
      end
      local expr,keys=counted_loop_expression(p,loop,state)
      if not expr then return end
      local result=p:unique('do_result')
      with_column(result,expr)
      if branches and branches[loop] then
        branches[loop]={array=col(result)..'["rows1"]',keys=keys}
      end
      if snapshots then
        local row=p:unique('do_row')
        local array=loop_field(d,result,'rows'..n.site)
        transform('expanded',current..'.withColumn('..py_literal(row)..', F.explode(F.col('..py_literal(array)..')))')
        for i,col in ipairs(n.columns) do
          bind_column(state,col,loop_field(d,row,keys[i]),true)
        end
      else
        for i,entry in ipairs(loop.plan.fields) do
          bind_column(state,entry.final,loop_field(d,result,keys[i]),true)
        end
      end
      return state
    elseif n.kind=='UnionAll' and not n.alignment then
      local union=p:unique('df_union')
      if clean and not p.native_names and #n.inputs>1 and not ctx.options.retain_macros and not ctx.options.spark_lazy_work then
        local names,projection,bindings=aligned_scans(n)
        if names then
          local args={}
          for i,field in ipairs(projection) do args[i]=expression(field) end
          local project=call('spark.table(source_table).selectExpr',args)
          add(union..' = None')
          add('for source_table in (\n    '..table.concat(names,',\n    ')..',\n):')
          add('    source_rows = '..project:gsub('\n','\n    '))
          add('    '..union..' = source_rows if '..union..' is None else '..union..'.unionByName(source_rows)')
          transform('union',union)
          return {bindings=bindings}
        end
      end
      local state
      for i,child in ipairs(n.inputs) do
        state=relation(child,n.schema)
        if not state then return end
        flush(state)
        add(i==1 and union..' = '..current or union..' = '..union..'.unionByName('..current..')')
      end
      transform('union',union)
      return state
    elseif column_builder and (n.kind=='WindowState' or n.kind=='QueueState' or n.kind=='GroupFlag') then
      local state=relation(n.input)
      if not state then return end
      flush(state)
      return window_state(n,state)
    elseif n.kind~='Filter' and n.kind~='Compute' and
        (n.kind~='Project' or n.phase~='set_alignment') then
      return
    end
    local state=relation(n.input)
    if not state then return end
    if n.kind=='Filter' then
      flush(state)
      local native=p.native_names and column_builder and column_builder.predicate(n.condition,ctx,function(node)
        local name=state.bindings[version(node.version_id)]
        if name then return col(name) end
      end)
      local predicate=native or p:predicate(n.condition,state,n)
      if not predicate then return end
      transform('filtered',call(current..'.filter',{native or call('F.expr',{expression(predicate)})}))
    elseif n.kind=='Compute' then
      for _,a in ipairs(n.assignments) do
        if required and not required[a.version_id] then goto continue end
        if windows and windows.aliases[a.version_id] then
          state.bindings[a.version_id]=state.bindings[windows.aliases[a.version_id]]
          goto continue
        end
        if windows and windows.plans[a] then
          flush(state)
          if not window_state(a,state) then return end
          goto continue
        end
        local e=windows and windows.expressions[a] or a.expression
        local batch=(e.kind=='literal' and not e.macro_parts) or e.kind=='variable' or e.kind=='missing'
        if state.pending and (not batch or state.pending_versions[e.version_id]) then flush(state) end
        local runtime=(p.native_names or not (clean and batch)) and runtime_expression(e,state,n)
        runtime=assigned(runtime,e,a)
        if runtime and batch then
          bind_column(state,a,nil,true,runtime)
        elseif runtime then
          local alias=p:alias(a.version_id,a.name)
          transform('derived',call(current..'.withColumn',{py_literal(alias),runtime}))
          state.bindings[a.version_id]=alias
        else
          local expr=p:expr(e,state,n)
          if not expr then return end
          bind_column(state,a,expr,batch)
        end
        ::continue::
      end
    else
      flush(state)
      if clean and not expected then
        local identity=true
        for _,c in ipairs(n.columns) do
          local e=c.expression
          if e.kind~='variable' or (c.version_id and c.version_id~=e.version_id) then identity=false;break end
        end
        if identity then return state end
      end
      local fields,bindings={},{}
      for i,c in ipairs(n.columns) do
        local v=expected and expected[i].version_id or c.version_id or c.expression.version_id
        if not v then return end
        local alias=p:alias(v)
        if p.native_names then
          local expr=runtime_expression(c.expression,state,n)
          if not expr then return end
          expr=assigned(expr,c.expression,expected and expected[i] or c)
          fields[i]=expr..'.alias('..py_literal(alias)..')'
        else
          local expr=c.expression.kind=='missing' and p:missing(c.expression,c.type,n) or
            p:expr(c.expression,state,n)
          if not expr then return end
          fields[i]=expr..' AS '..quote(d,alias)
        end
        bindings[v]=alias
      end
      select(fields,p.native_names)
      state.bindings=bindings
    end
    return state
  end
  if loop_sites then
    local state=relation(source.input)
    if not state then return end
    flush(state)
    local result,keys=dataframe_fold(source,state)
    if not result or unsupported then return end
    local targets,by_target={},{}
    local snapshot=p:unique('do_row')
    for _,site in ipairs(loop_sites) do
      local emit=site.root
      local rows=emit.input.input
      local refs,fields={},{}
      for i,c in ipairs(rows.columns) do refs[c.version_id]=keys[i] end
      for i,c in ipairs(emit.input.columns) do
        local id=version(c.version_id)
        local key=refs[id]
        local value=key and col(snapshot)..'['..py_literal(key)..']' or state.bindings[id] and col(state.bindings[id])
        if not value then return end
        local output=site.schema.columns[i]
        fields[i]=value..'.cast('..py_literal(unit(c) and dtype(c) or output.spark_type:lower())..
          ').alias('..python.identifier(ctx.macro_parameters,'columns',output.name)..')'
      end
      local name=emit.target.name
      local target=by_target[name]
      if not target then
        target={name=name,fields=fields,sites={}}
        targets[#targets+1]=target
        by_target[name]=target
      else
        for i,field in ipairs(fields) do if target.fields[i]~=field then return end end
      end
      target.sites[#target.sites+1]=rows.site
    end
    local cache=#targets>1 and not ctx.options.spark_lazy_work
    if cache then add(current..' = '..current..'.persist()');add('try:') end
    for _,target in ipairs(targets) do
      local frame=call(loop_rows(current,result,target.sites,snapshot)..'.select',target.fields)
      local write=python.write(ctx,frame,target.name,table_name(d,target.name))
      add(cache and '    '..write:gsub('\n','\n    ') or write)
    end
    if cache then add('finally:\n    '..current..'.unpersist()') end
    return lines
  end
  local state=relation(source)
  if not state then return end
  flush(state)
  if unsupported then return end
  local function native_field(c,output)
    local name=state.bindings[version(c.version_id)]
    if not name then return end
    local value=col(name)
    if not native_inputs[c.version_id] and not unit(c) then value=value..'.cast('..py_literal(output.spark_type:lower())..')' end
    return value..'.alias('..python.identifier(ctx.macro_parameters,'columns',output.name)..')'
  end
  if branches then
    local arrays={}
    for _,emit in ipairs(graph.roots) do
      local rows=emit.input.input
      local loop=rows.kind=='LoopRows' and branches[rows.input]
      local refs,fields={},{}
      if loop then
        for i,c in ipairs(rows.columns) do refs[c.version_id]=loop.keys[i] end
      end
      for i,c in ipairs(emit.input.columns) do
        local key=refs[c.version_id]
        local output=tables[1].columns[i]
        fields[i]=key and 'row['..py_literal(key)..'].alias('..py_literal(output.name)..')'
          or native_field(c,output)
        if not fields[i] then return end
      end
      local snapshot=call('F.struct',fields)
      if loop then
        arrays[#arrays+1]=call('F.transform',{loop.array,'lambda row: '..snapshot})
      else
        if emit.guard then
          local test=p.native_names and column_builder and column_builder.predicate(emit.guard,ctx,function(c)
            local name=state.bindings[version(c.version_id)]
            if name then return col(name) end
          end)
          if not test then
            local sql=p:predicate(emit.guard,state,emit)
            if not sql then return end
            test=call('F.expr',{expression(sql)})
          end
          snapshot=call('F.when',{test,snapshot})
        end
        arrays[#arrays+1]=call('F.array',{snapshot})
      end
    end
    if unsupported then return end
    local rows=call('F.filter',{call('F.concat',arrays),'lambda row: row.isNotNull()'})
    transform('snapshots',call(current..'.select',{call('F.explode',{rows})..'.alias("snapshot")'})..'.select("snapshot.*")')
    add(python.write(ctx,current,root.target.name,table_name(d,root.target.name)))
    return lines,current
  end
  if outputs then
    local function resolve(node)
      local name=state.bindings[version(node.version_id)]
      if name then return col(name) end
    end
    -- Build each predicate after materializing the common window columns.
    -- Project only the versions visible at that particular OUTPUT site.
    for _,item in ipairs(outputs) do
      local snapshots={}
      for _,emit in ipairs(item.sites) do
        local condition
        if emit.guard then
          condition=column_builder.predicate(emit.guard,ctx,resolve)
          if not condition then return end
        end
        local fields={}
        for i,c in ipairs(emit.input.columns) do
          fields[i]=native_field(c,item.schema.columns[i])
          if not fields[i] then return end
        end
        if #item.sites==1 then
          local frame=condition and call(current..'.filter',{condition}) or current
          item.frame=call(frame..'.select',fields)
        else
          local snapshot=call('F.struct',fields)
          snapshots[#snapshots+1]=condition and call('F.when',{condition,snapshot}) or snapshot
        end
      end
      if #snapshots>0 then
        -- Emit in site order per observation without running its windows
        -- twice. A non-null struct with all missing fields is still a row.
        local rows=call('F.filter',{call('F.array',snapshots),'lambda row: row.isNotNull()'})
        item.frame=call(current..'.select',{call('F.explode',{rows})..'.alias("snapshot")'})..'.select("snapshot.*")'
      end
    end
    local cache=#outputs>1 and not ctx.options.spark_lazy_work
    if cache then add(current..' = '..current..'.persist()');add('try:') end
    for _,item in ipairs(outputs) do
      local write=python.write(ctx,item.frame,item.name,table_name(d,item.name))
      add(cache and '    '..write:gsub('\n','\n    ') or write)
    end
    if cache then add('finally:\n    '..current..'.unpersist()') end
    return lines
  end
  local fields={}
  for i,c in ipairs(project.columns) do
    local expr=p:ref(state,c.version_id,project)
    if not expr then return end
    local output=tables[1].columns[i]
    if p.native_names then
      fields[i]=native_field(c,output)
    elseif native_inputs[c.version_id] then
      local alias=quote(d,output.name)
      fields[i]=expr==alias and expr or expr..' AS '..alias
    else
      fields[i]=spark_output.field(d,expr,output)
    end
  end
  if inline_order then
    local name=assert(state.bindings[inline_order.version_id])
    fields[#fields+1]=col(name)..'.alias('..py_literal(inline_order.name)..')'
  end
  select(fields,p.native_names)
  if unsupported then return end
  if root.target.properties and root.target.properties.put_record then
    add('queries.append('..current..')')
  elseif deployment then
    add(python.write(ctx,current,root.target.name,table_name(d,root.target.name),inline_order))
  else
    add('df.write.format('..py_literal(ctx.options.spark_table_provider or 'parquet')..
    ').mode("error").saveAsTable('..python.identifier(ctx.macro_parameters,'tables',root.target.name,table_name(d,root.target.name))..')')
  end
  return lines,current
end

--- @param ir table Validated lowering IRSubgraph/IRProgram or nodes.Program
--- @param ctx table {dialect, expressions?, debug?, missing_policy?, options?}
--- @return table SqlBundle {statements,metadata}
--- @return table Diagnostic[]
function M.emit(ir,ctx)
  local ds={}
  local bundle={statements={},metadata={authoritative=false,output_count=0,
    cte_count=0,duplicated_upstream=false,shared_materialization=false,
    performance_notes={}}}
  if type(ctx)~='table' or type(ctx.dialect)~='table' then
    return bundle,{diagnostic('DIA-001','DATA-step emitter requires ctx.dialect',span(ir))}
  end
  local d=ctx.dialect
  if type(d.quote_identifier)~='function' then
    return bundle,{diagnostic('DIA-002','Dialect missing quote_identifier',span(ir))}
  end
  if ctx.expressions==nil then
    local ok,mod=pcall(require,'sas2pyspark.transpilers.expressions')
    if ok then ctx=shallow(ctx);ctx.expressions=mod end
  end
  if not ctx.expressions or type(ctx.expressions.emit)~='function' then
    return bundle,{diagnostic('SQL-EXPR-001',
      'Missing expressions.emit: supply sas2pyspark.transpilers.expressions or ctx.expressions',span(ir))}
  end
  if type(ir)~='table' then
    return bundle,{diagnostic('SQL-IR-001','Expected validated DATA-step IR graph')}
  end
  if ir.kind=='IRProgram' and (ir.validated~=true or ir.authoritative~=true) then
    return bundle,{diagnostic('SQL-IR-002','Refusing unvalidated/non-authoritative IRProgram',span(ir))}
  end
  ctx=shallow(ctx)
  local requested_policy=ctx.missing_policy or (ctx.options and ctx.options.missing_policy)
  if ir.kind=='IRProgram' and ir.missing_policy and requested_policy and
     ir.missing_policy~=requested_policy then
    return bundle,{diagnostic('SQL-POLICY-001',
      'Emission missing-value policy disagrees with validated lowering policy',span(ir))}
  end
  ctx.missing_policy=requested_policy or ir.missing_policy
  ctx.debug=ctx.debug or (ctx.options and ctx.options.debug)
  if ir.kind=='IRProgram' then
    -- One lowered subgraph corresponds to ONE SAS DATA step. Repeated target
    -- names in different steps are replacement events, never extra OUTPUT
    -- observations. Keep step-local helper registries and CTE plans isolated.
    local seen_targets={}
    local data_steps=0
    local collected={}
    for _,g in ipairs(ir.subgraphs or {}) do
      if g.source_kind~='data_step' then
        return bundle,{diagnostic('SQL-IR-MIXED','Use the program emitter for non-DATA subgraphs',span(g))}
      end
      if g.source_kind=='data_step' then
        data_steps=data_steps+1
        local subctx=shallow(ctx)
        subctx.replace_targets=shallow(seen_targets)
        subctx.stage_step=data_steps
        local result,issues=M.emit(g,subctx)
        for _,issue in ipairs(issues or {}) do ds[#ds+1]=issue end
        if errors(ds) then return bundle,ds end
        for _,stmt in ipairs(result.statements) do
          collected[#collected+1]=stmt
        end
        local meta=result.metadata
        bundle.metadata.output_count=bundle.metadata.output_count+meta.output_count
        bundle.metadata.cte_count=bundle.metadata.cte_count+meta.cte_count
        bundle.metadata.duplicated_upstream=bundle.metadata.duplicated_upstream or
          meta.duplicated_upstream
        bundle.metadata.shared_materialization=bundle.metadata.shared_materialization or
          meta.shared_materialization
        for _,note in ipairs(meta.performance_notes or {}) do
          bundle.metadata.performance_notes[#bundle.metadata.performance_notes+1]=note
        end
        for _,r in ipairs(g.roots or {}) do
          if r.kind=='Emit' and type(r.target)=='table' and
             type(r.target.name)=='string' then
            seen_targets[lower(r.target.name)]=true
          end
        end
      end
    end
    if data_steps==0 then
      return bundle,{diagnostic('SQL-OUTPUT-004','IRProgram has no DATA steps',span(ir))}
    end
    bundle.statements=collected
    bundle.metadata.authoritative=true
    bundle.metadata.data_step_count=data_steps
    return bundle,ds
  end
  local groups,err=group_roots(ir)
  if not groups then
    return bundle,{diagnostic('SQL-IR-003',err,span(ir))}
  end
  if #groups==0 then
    return bundle,{diagnostic('SQL-OUTPUT-004','DATA step has no output roots',span(ir))}
  end
  local shared_hook=type(d.emit_shared_outputs)=='function' and d.emit_shared_outputs or nil
  if shared_hook and ctx.replace_targets and
      d.shared_outputs_support_replacement~=true then
    for _,group in ipairs(groups) do
      if ctx.replace_targets[lower(group.name)] then
        return bundle,{diagnostic('DIA-OUTPUT-REDEFINE',
          'Shared-output dialect hook has not certified target replacement',
          span(group.events[1]))}
      end
    end
  end
  local event_count=0
  for _,group in ipairs(groups) do event_count=event_count+#group.events end
  if event_count>1 and not shared_hook then
    local issue=replay_issue(groups)
    if issue then
      return bundle,{diagnostic('SQL-OUTPUT-REPLAY',
        issue..'; multiple output tables require shared materialization or replay proof',span(ir))}
    end
  end
  local stage,cte_total=nil,0
  if not shared_hook and #groups>1 and (ctx.python_stage_name or
      d.create_staging_table_as and ctx.options and ctx.options.spark_stage_run_id) then
    local staging=planner(ctx,ir,ds)
    stage=stage_merge(staging,ir,groups)
    cte_total=#staging.ctes
  end
  if errors(ds) then return bundle,ds end
  local statement_sets={}
  local shared_plans={}
  for _,group in ipairs(groups) do
    local p=planner(ctx,ir,ds)
    plan_projections(p,group.events)
    if stage then
      for _,c in ipairs(stage.relation.columns) do p.reserved[lower(c.alias)]=true end
      p.memo[stage.prefix]=p:prune(stage.relation,p.live[stage.prefix])
    end
    local queries,reference_columns,projected={},nil,false
    for _,root in ipairs(group.events) do
      local st=render(p,input(root))
      if not st then break end
      local cols=outputs_from_root(p,root,st)
      if not cols then break end
      if not reference_columns then reference_columns=cols
      else
        if #cols~=#reference_columns then
          p:err('SQL-OUTPUT-005','Multiple OUTPUT events have incompatible output schemas',root);break
        end
        for j,c in ipairs(cols) do
          local prev=reference_columns[j]
          if lower(name(prev.name))~=lower(name(c.name)) or
             (prev.type and c.type and prev.type.kind~=c.type.kind) then
            p:err('SQL-OUTPUT-006','OUTPUT events have different names/types',root);break
          end
        end
        if errors(ds) then break end
      end
      local project
      if d.project_output_field and #group.events==1 and not st.union_branches and not shared_hook then
        local target=table_name(d,group.name)
        project=function(i,name,value) return d.project_output_field(target,i,name,value) end
        projected=true
      end
      local query=event_select(p,root,st,cols,project)
      if not query then break end
      queries[#queries+1]=query
    end
    if errors(ds) then break end
    if #queries>0 then
      local combined=table.concat(queries,'\nUNION ALL\n')
      if #p.ctes>0 then combined='WITH '..table.concat(p.ctes,',\n')..'\n'..combined end
      shared_plans[#shared_plans+1]={target=group.name,query=combined,
        columns=reference_columns,source_span=span(group.events[1])}
      local statements
      local properties=group.events[1].target.properties
      if properties and properties.put_record then
        statements={{kind='put_record',sql=combined,source_span=span(group.events[1])}}
      elseif not shared_hook then
        statements=storage_statements(p,group.name,combined,
          reference_columns,span(group.events[1]),projected)
      else
        statements={}
      end
      if errors(ds) then break end
      -- Output-statement generation may return nil for unavailable strategies.
      if statements then
        for _,s in ipairs(statements) do
          if type(s.sql)~='string' or s.sql=='' then
            p:err('DIA-OUTPUT-002','Dialect returned empty SQL',group.events[1]);break
          end
        end
        if errors(ds) then break end
        statement_sets[#statement_sets+1]=statements
      end
      cte_total=cte_total+#p.ctes
    end
  end
  if errors(ds) then return bundle,ds end
  if shared_hook then
    local ok,shared,extra=pcall(shared_hook,shared_plans,ctx)
    if not ok then
      return bundle,{diagnostic('DIA-OUTPUT-SHARED',tostring(shared),span(ir))}
    end
    for _,di in ipairs(extra or {}) do ds[#ds+1]=di end
    if errors(ds) then return bundle,ds end
    if type(shared)~='table' or #shared==0 then
      return bundle,{diagnostic('DIA-OUTPUT-SHARED',
        'Dialect shared output hook returned no statements',span(ir))}
    end
    for _,stmt in ipairs(shared) do
      if type(stmt.sql)~='string' or stmt.sql=='' then
        return bundle,{diagnostic('DIA-OUTPUT-SHARED',
          'Dialect shared output hook returned invalid statements',span(ir))}
      end
      bundle.statements[#bundle.statements+1]=stmt
    end
    bundle.metadata.shared_materialization=true
  else
    if stage and stage.create then bundle.statements[#bundle.statements+1]=stage.create end
    for _,group in ipairs(statement_sets) do
      for _,stmt in ipairs(group) do bundle.statements[#bundle.statements+1]=stmt end
    end
    if stage and stage.cleanup then
      bundle.statements[#bundle.statements+1]=stage.cleanup
      bundle.metadata.shared_materialization=true
    end
    if stage and stage.query then bundle.metadata.python_stage=stage end
  end
  bundle.metadata.authoritative=true
  bundle.metadata.output_count=#groups
  bundle.metadata.cte_count=cte_total
  if #groups>1 and not shared_hook and not stage then
    bundle.metadata.duplicated_upstream=true
    bundle.metadata.performance_notes[1]='Separate CTAS/INSERT statements repeat upstream evaluation unless the dialect supports safe multi-target materialization.'
    ds[#ds+1]=diagnostic('SQL-PERF-001',bundle.metadata.performance_notes[1],
      span(ir),'info')
  end
  return bundle,ds
end
return M
