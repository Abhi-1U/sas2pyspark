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

--- SQL-neutral lowering for a *validated* SAS semantic model.
-- Contract (fields marked required are consumed, not reconstructed from AST):
-- program = { steps = {step,...}, validation = optional_validation }
-- step = {kind='data_step'|'proc', span, inputs={ {name, columns={
--   {name,type,version_id,attributes?},...},where?,order?} },
--   statements={...}, output_targets={ {name,keep?,drop?,rename?,span?},...},
--   final_versions={ {name,version_id,type,attributes?},...} }
-- assignment = {kind='assign', target={name,version_id,type}, expr, span}
-- references = {kind='variable', name, version_id, type, span}
-- IF = {kind='if', test, then_body={...}, else_body={...}, span};
-- subset_if = {kind='subset_if',test,span}; delete = {kind='delete',span};
-- output = {kind='output',targets={...},span}. Stateful statements must
-- supply a validator-certified `state_plan` ({kind,order,partition?,frame?,
-- target,expression?,...}) and may not be inferred by lowering.
-- `ctx.validation`/`validation` = {ok=true, guarantees={ [id]=true }}.
-- A guarantee-bearing statement has `validation_key` and MUST be certified.
-- Every input/proc must have schema information; no guessing from AST.
-- The output is a graph: shared read/compute nodes, separate Emit branches,
-- rather than an ordered SQL string. Expressions use semantic operators only.

local I = require("sas2pyspark.ir.nodes")
local M = {}
local function copy(t)
  if type(t) ~= 'table' then return t end
  local r = {}; for k,v in pairs(t) do r[k] = copy(v) end; return r
end
local function ordered_values(t)
  if not t then return {} end
  assert(type(t)=='table', 'expected an array')
  for k in pairs(t) do assert(type(k)=='number' and k>=1 and k%1==0,
    'expected array, not hash table') end
  local n=0; for _ in pairs(t) do n=n+1 end
  for i=1,n do assert(t[i]~=nil,'sparse array in semantic model') end
  return t
end
local function diagnostic(code,message,span)
  return {code=code,severity='error',message=message,span=copy(span),notes={},hints={}}
end
local function origin(o)
  assert(type(o)=='table', 'semantic item missing source span')
  if type(o.origin)=='table' and type(o.origin.span)=='table' then
    local result=copy(o.origin)
    result.source_kind=result.source_kind or o.kind or 'semantic'
    return result
  end
  assert(type(o.span)=='table', 'semantic item missing source span')
  return {span=copy(o.span), source_kind=o.kind or 'semantic'}
end
local function new_context(opts, validation)
  return {opts=opts or {}, validation=validation, serial=0, internals={},
    active_internals={}, internal_names={}, internal_versions={},
    global_internal_names={}, reserved_names={},
    diagnostics={}, nodes={}, roots={}}
end
-- Standalone lower_data_step/lower_proc callers can use the same allocator.
function M.context(validation, opts) return new_context(opts, validation) end
local function append(ctx, d) ctx.diagnostics[#ctx.diagnostics+1]=d end
local function node(ctx,kind,source,props)
  -- One authoritative constructor/schema lives in nodes.lua.  We intentionally
  -- retain the input/Emit fields consumed by the existing optimizer/emitter.
  return I.lowered_node(ctx,kind,source,props)
end
local function normalize_name(name)
  return string.lower(assert(name, 'column name required'))
end
local function register_helper(ctx, helper)
  if type(helper)=='string' then helper={name=helper,compiler_generated=true} end
  assert(type(helper)=='table' and type(helper.name)=='string',
    'internal column registration needs a name')
  assert(helper.compiler_generated==true,
    'internal column registrations must carry compiler_generated=true')
  local key=normalize_name(helper.name)
  local version=helper.version_id
  -- Helpers may not share a spelling with any real user column in the
  -- compilation.  Version metadata is additionally retained for projection.
  assert(not ctx.reserved_names[key],
    'internal helper name collides with a user column: '..helper.name)
  assert(not ctx.global_internal_names[key],
    'compiler helper name registered twice: '..helper.name)
  ctx.global_internal_names[key]=true
  if version~=nil then
    assert(not ctx.internal_versions[version], 'duplicate helper version')
    ctx.internal_versions[version]=true
  else
    assert(not ctx.internal_names[key], 'duplicate internal helper name')
    ctx.internal_names[key]=true
  end
  ctx.internals[#ctx.internals+1]=helper.name
  ctx.active_internals[#ctx.active_internals+1]=helper.name
end
-- Compiler helpers never derive their identity from a reserved-looking user
-- name.  Names are collision checked against the actual semantic PDV.
local function internal(ctx,label)
  local name
  repeat
    ctx.serial=ctx.serial+1
    name='__sas_ir_'..label..'_'..ctx.serial
  until not ctx.reserved_names[normalize_name(name)] and
        not ctx.internal_names[normalize_name(name)]
  register_helper(ctx,{name=name,compiler_generated=true})
  return name
end
local function reserve_user_columns(ctx,step)
  -- The compiler's explicit step.internal_columns registry is a trusted helper
  -- declaration.  Output snapshots may omit the helper flag on a column; the
  -- registry's name AND version (when available) identify that column.
  local helpers={}
  for _,h in ipairs(ordered_values(step.internal_columns)) do
    local name,version
    if type(h)=='string' then name=h
    elseif type(h)=='table' then name=h.name; version=h.version_id end
    assert(type(name)=='string','internal column entry needs a name')
    helpers[normalize_name(name)]=version or true
  end
  local function scan(columns,is_input)
    for _,c in ipairs(ordered_values(columns)) do
      local attr=c.attributes or {}
      local marker=c.name and helpers[normalize_name(c.name)]
      local registered_helper=not is_input and marker and
        (marker==true or c.version_id==marker)
      if c.name and not registered_helper and not (
          c.compiler_generated==true or c.internal==true or
          c.is_internal==true or c.internal_column==true or
          c.is_helper==true or c.helper==true or c.generated_by=='compiler' or
          attr.compiler_generated==true or attr.internal==true or
          attr.is_helper==true) then
        ctx.reserved_names[normalize_name(c.name)]=true
      end
    end
  end
  scan(step.final_versions,false)
  scan(step.input_schema,true)
  for _,input in ipairs(ordered_values(step.inputs)) do scan(input.columns,true) end
  local function statements(body)
    for _,st in ipairs(ordered_values(body)) do
      if st.kind=='output' then scan(st.output_versions,false) end
      if st.kind=='if' then
        statements(st.then_body)
        statements(st.else_body)
      end
    end
  end
  statements(step.statements)
end
local function compiler_flag(c)
  local a=c.attributes or {}
  return c.compiler_generated==true or c.internal==true or
    c.is_internal==true or c.internal_column==true or
    c.is_helper==true or c.helper==true or c.generated_by=='compiler' or
    a.compiler_generated==true or a.internal==true or a.is_helper==true
end
local function register_annotated_helpers(ctx,step)
  local function scan(columns)
    for _,c in ipairs(ordered_values(columns)) do
      if c.name and compiler_flag(c) then
        local key=normalize_name(c.name)
        if ctx.global_internal_names[key] then
          local same_step=false
          for _,existing in ipairs(ctx.active_internals) do
            if normalize_name(existing)==key then same_step=true;break end
          end
          assert(same_step,'compiler helper name reused across steps: '..c.name)
        else
          register_helper(ctx,{name=c.name,version_id=c.version_id,
            compiler_generated=true})
        end
      end
    end
  end
  scan(step.final_versions)
  scan(step.input_schema)
  for _,input in ipairs(ordered_values(step.inputs)) do scan(input.columns) end
  local function statements(body)
    for _,st in ipairs(ordered_values(body)) do
      if st.kind=='output' then scan(st.output_versions) end
      if st.kind=='if' then statements(st.then_body);statements(st.else_body) end
    end
  end
  statements(step.statements)
end
local function is_internal_column(ctx,c)
  local attr=c.attributes or {}
  if c.compiler_generated==true or c.internal==true or c.is_internal==true or
     c.internal_column==true or c.is_helper==true or c.helper==true or
     c.generated_by=='compiler' or attr.compiler_generated==true or
     attr.internal==true or attr.is_helper==true then return true end
  if c.version_id~=nil and ctx.internal_versions[c.version_id] then return true end
  -- For a helper registered by name without a version, never hide a known
  -- user-defined column with the same name.
  local key=normalize_name(c.name)
  return ctx.internal_names[key]==true and not ctx.reserved_names[key]
end
local function verified(ctx,item,reason)
  assert(ctx.validation and ctx.validation.ok == true,
    'lowering requires successful semantic validation')
  local key=item.validation_key
  assert(type(key)=='string' and key~='', reason..' requires validation_key')
  assert(ctx.validation.guarantees and ctx.validation.guarantees[key]==true,
    reason..' lacks validator guarantee '..key)
end
local expr_kinds={literal=true,missing=true,variable=true,binary=true,
  unary=true,call=true,conditional=true,cast=true,between=true,in_list=true,
  is_missing=true,like=true}
-- Copy validated semantic metadata, not the parser's raw source/AST fields.
-- Non-structural keys intentionally pass through to accommodate new semantic
-- comparison and function annotations without changing this module each time.
local expr_children={left=true,right=true,operand=true,args=true,test=true,
  if_true=true,if_false=true,low=true,high=true,values=true,pattern=true}
local parser_only={kind=true,span=true,origin=true,raw=true,raw_text=true,
  source_text=true,tokens=true,ast=true,ast_node=true,syntax=true,
  source_node=true,source=true,sql=true,sql_text=true}
local lower_expr
lower_expr=function(expr,ctx)
  assert(type(expr)=='table' and expr_kinds[expr.kind],
    'lower_expr expects analyzed expression kind')
  local e={kind=expr.kind,origin=origin(expr)}
  for k,v in pairs(expr) do
    if not parser_only[k] and not expr_children[k] then
      -- Includes comparison semantics, operand types/coercions, function
      -- semantics, resolved signatures, SAS missing/padding information, etc.
      e[k]=copy(v)
    end
  end
  if expr.kind=='variable' then
    assert(expr.version_id~=nil, 'unresolved variable version: '..tostring(expr.name))
  elseif expr.kind=='missing' then
    assert(expr.missing_kind, 'missing kind required')
  elseif expr.kind=='binary' then
    e.operator=assert(expr.operator)
    e.left=lower_expr(expr.left,ctx);e.right=lower_expr(expr.right,ctx)
  elseif expr.kind=='unary' or expr.kind=='cast' or expr.kind=='is_missing' then
    e.operand=lower_expr(expr.operand,ctx)
  elseif expr.kind=='call' then
    e.function_id=assert(expr.function_id, 'call must resolve semantic function id')
    e.args={};for _,a in ipairs(ordered_values(expr.args)) do
      e.args[#e.args+1]=lower_expr(a,ctx) end
  elseif expr.kind=='conditional' then
    e.test=lower_expr(expr.test,ctx);e.if_true=lower_expr(expr.if_true,ctx)
    e.if_false=lower_expr(expr.if_false,ctx)
  elseif expr.kind=='like' then
    e.value=lower_expr(expr.value,ctx);e.pattern=lower_expr(expr.pattern,ctx)
  elseif expr.kind=='between' then
    e.value=lower_expr(expr.value,ctx);e.low=lower_expr(expr.low,ctx)
    e.high=lower_expr(expr.high,ctx)
    e.negated=expr.negated==true
  elseif expr.kind=='in_list' then
    e.value=lower_expr(expr.value,ctx);e.values={};e.negated=expr.negated==true
    for _,a in ipairs(ordered_values(expr.values)) do
      e.values[#e.values+1]=lower_expr(a,ctx) end
  end
  local policy=ctx.opts.missing_policy or 'preserve'
  assert(e.missing_policy==nil or e.missing_policy==policy,
    'validated expression missing_policy differs from compilation policy')
  e.missing_policy=policy
  return e
end
function M.lower_expr(expr,ctx)
  ctx=ctx or new_context()
  return lower_expr(expr,ctx),ctx.diagnostics
end

local function col_name(c) return assert(c.name,'column name missing') end
local function schema_of(inputs)
  local result,seen={},{}
  for _,input in ipairs(inputs) do
    for _,c in ipairs(ordered_values(input.columns)) do
      local name=col_name(c); local key=c.key or string.lower(name)
      if not seen[key] then
        seen[key]=true; result[#result+1]=copy(c)
      else
        for _,existing in ipairs(result) do
          if (existing.key or string.lower(existing.name))==key then
            -- Final reconciled type MUST be supplied on the step schema for conflicts.
            if type(existing.type)~='table' or type(c.type)~='table' or
               existing.type.kind~=c.type.kind then
              error('incompatible SET input column types; semantic phase must resolve '..name)
            end
            break
          end
        end
      end
    end
  end
  return result
end
local function scan_inputs(step,ctx)
  local inputs=ordered_values(assert(step.inputs,'DATA step needs inputs array'))
  if step.inline then
    return node(ctx,'Values',step.inline,{columns=copy(step.inline.columns),
      rows=copy(step.inline.rows),order=copy(step.inline.order)})
  end
  if #inputs==0 then
    return node(ctx,'OneRow',step,{schema={},order=nil})
  end
  local function scan(input,idx)
    local s=node(ctx,'Scan',input,{dataset=assert(input.name),columns=copy(input.columns),
      full_width=input.full_width,order=copy(input.order),sequence_index=idx,lookups=copy(input.lookups),
      slice=copy(input.slice),count_name=input.count_name,count_sources=copy(step.count_sources)})
    if input.where and s.slice then
      s.slice.condition=lower_expr(input.where,ctx)
    elseif input.where then
      s=node(ctx,'Filter',input.where,{input=s,condition=lower_expr(input.where,ctx),
        phase='input_where'})
    end
    return s
  end
  if step.merge then
    local joined=scan(inputs[1],1)
    for i,plan in ipairs(step.merge_plans or {step.merge}) do
      local pair=copy(plan)
      if step.merge.left_marker then pair.left_only=false end
      joined=node(ctx,'MatchMerge',step,{inputs={joined,scan(inputs[i+1],i+1)},plan=pair})
    end
    return joined
  end
  local schema=copy(step.input_schema or schema_of(inputs))
  local aligned={}
  for idx,input in ipairs(inputs) do
    local s=scan(input,idx)
    if input.position then
      s=node(ctx,'WindowState',input,{input=s,plan={kind='iteration_number',
        target=copy(input.position.target),order=copy(input.position.order)}})
    end
    local names={};for _,c in ipairs(ordered_values(input.columns)) do
      names[c.key or string.lower(c.name)]=c end
    local projections={}
    for _,c in ipairs(schema) do
      local source=names[c.key or string.lower(c.name)]
      if c.set_flag or c.set_input then
        local value=c.set_input and idx or (c.set_flag==idx and 1 or 0)
        projections[#projections+1]={name=c.name,type=copy(c.type),version_id=c.version_id,
          expression={kind='literal',type=copy(c.type),value=value,origin=origin(input)}}
      elseif c.set_position then
        local target=input.position.target
        projections[#projections+1]={name=c.name,type=copy(c.type),version_id=c.version_id,
          expression={kind='variable',type=copy(c.type),name=target.name,version_id=target.version_id,
            origin=origin(input)}}
      elseif source then
        assert(source.version_id~=nil,'input column requires resolved version_id')
        local conversion=input.conversions and input.conversions[source.version_id]
        projections[#projections+1]={name=c.name,type=copy(c.type),
          version_id=conversion and c.version_id,
          expression=conversion and lower_expr(conversion,ctx) or
          {kind='variable',name=source.name,version_id=source.version_id,
          type=copy(source.type),origin=origin(input)}}
      else
        projections[#projections+1]={name=c.name,type=copy(c.type),
          expression={kind='missing',missing_kind=c.type and c.type.kind=='character'
            and 'blank' or 'ordinary',type=copy(c.type),origin=origin(input),
            null_represents_ordinary_missing=true,
            missing_policy=ctx.opts.missing_policy or 'preserve'}}
      end
    end
    aligned[#aligned+1]=node(ctx,'Project',input,{input=s,columns=projections,
      phase='set_alignment'})
  end
  if #aligned==1 then return aligned[1] end
  return node(ctx,'UnionAll',step,{inputs=aligned,schema=schema,
    concatenation_order='input_sequence',
    -- An order key for within-input rows is NOT synthesized here.
    order=copy(step.concatenation_order)})
end
local function final_projection(ctx,input,target,step,versions)
  local columns={}
  local keep,drop,rename={},{},{}
  for _,n in ipairs(ordered_values(target.keep)) do keep[string.lower(n)]=true end
  for _,n in ipairs(ordered_values(target.drop)) do drop[string.lower(n)]=true end
  for k,v in pairs(target.rename or {}) do rename[string.lower(k)]=v end
  versions=assert(versions or step.final_versions,'output-time variable versions required')
  for _,c in ipairs(ordered_values(versions)) do
    local key=string.lower(c.name)
    if not drop[key] and (not target.keep or keep[key]) and
       c.temporary~=true and c.automatic~=true and
       not is_internal_column(ctx,c) then
      columns[#columns+1]={name=rename[key] or c.name,source_name=c.name,
        version_id=assert(c.version_id),type=copy(c.type),attributes=copy(c.attributes),
        origin=origin(step)}
    end
  end
  return node(ctx,'Project',target.span and target or step,{input=input,
    columns=columns,phase='final_output',remove_internal=copy(ctx.active_internals)})
end
local function emit(ctx,input,step,statement,targets,guard)
  for _,t in ipairs(targets) do
    local projection=final_projection(ctx,input,t,step,
      statement and assert(statement.output_versions,
        'explicit OUTPUT requires output_versions snapshot') or step.final_versions)
    ctx.roots[#ctx.roots+1]=node(ctx,'Emit',statement or step,{
      input=projection,target={name=assert(t.name),properties=copy(t.properties)},
      guard=copy(guard),emission_point=statement and 'explicit' or 'automatic'})
  end
end
local function lookup_targets(step,names)
  if not names or #names==0 then return step.output_targets end
  local found={}
  for _,name in ipairs(names) do
    local match
    for _,t in ipairs(step.output_targets) do if t.name==name then match=t;break end end
    assert(match,'OUTPUT target not resolved: '..tostring(name))
    found[#found+1]=match
  end
  return found
end
local function lower_loop(st,ctx)
  local plan={guard=st.guard and lower_expr(st.guard,ctx),
    fields=copy(st.fields),body={},order=copy(st.order)}
  for i,field in ipairs(st.fields) do
    if field.reset then
      plan.fields[i].reset={guard=lower_expr(field.reset.guard,ctx),value=lower_expr(field.reset.value,ctx)}
    end
  end
  if st.condition then
    plan.test,plan.condition=st.test,lower_expr(st.condition,ctx)
  else
    plan.start,plan.stop=lower_expr(st.start,ctx),lower_expr(st.stop,ctx)
    plan.increment,plan.index=lower_expr(st.increment,ctx),copy(st.index)
  end
  for _,op in ipairs(st.body) do
    local lowered
    if op.kind=='assign' then
      lowered={target=copy(op.target),expression=lower_expr(op.expr,ctx),temporary=op.temporary}
    elseif op.kind=='counted_loop' then
      lowered={loop=lower_loop(op,ctx)}
    elseif op.kind=='continue' or op.kind=='leave' or op.kind=='unmatched_select' then
      lowered={skip=true,leave=op.kind=='leave',unmatched=op.kind=='unmatched_select',
        guard=op.guard and lower_expr(op.guard,ctx)}
      if lowered.leave then plan.can_leave=true end
    else
      lowered={site=op.site,guard=op.guard and lower_expr(op.guard,ctx)}
    end
    plan.body[#plan.body+1]=lowered
  end
  return plan
end
local lower_statements
lower_statements=function(statements,state,ctx,step)
  for _,st in ipairs(ordered_values(statements)) do
    local kind=st.kind
    if kind=='assign' then
      local t=assert(st.target);assert(t.version_id~=nil,'assignment target missing version')
      state.input=node(ctx,'Compute',st,{input=state.input,assignments={{
        name=assert(t.name),version_id=t.version_id,type=copy(t.type),
        expression=lower_expr(st.expr,ctx)}},stage=st.stage})
    elseif kind=='ordered_value' then
      local plan={kind=st.mode,order=copy(st.order),target=copy(st.target),
        expression=lower_expr(st.expr,ctx),depth=st.depth,difference=st.difference,round_unit=st.round_unit}
      if st.round_unit_expr then plan.round_unit_expr=lower_expr(st.round_unit_expr,ctx) end
      if st.guard then
        plan.guard=lower_expr(st.guard,ctx)
      end
      if st.initial then plan.initial=lower_expr(st.initial,ctx) end
      if st.reset then
        plan.reset={guard=lower_expr(st.reset.guard,ctx),value=lower_expr(st.reset.value,ctx)}
      end
      state.input=node(ctx,st.mode=='queue' and 'QueueState' or 'WindowState',st,
        {input=state.input,plan=plan})
    elseif kind=='retained_chain' then
      local plan={kind=kind,order=copy(st.order),inputs=copy(st.inputs),assignments={}}
      for i,op in ipairs(st.assignments) do
        plan.assignments[i]={target=copy(op.target),expression=lower_expr(op.expr,ctx),seed=op.seed}
      end
      state.input=node(ctx,'WindowState',st,{input=state.input,plan=plan})
    elseif kind=='ordered_sum' then
      local plan={kind='running_sum',order=copy(st.order),target=copy(st.target),
        initial=st.initial,expression=lower_expr(st.expr,ctx)}
      if st.reset then
        plan.reset={guard=lower_expr(st.reset.guard,ctx),value=lower_expr(st.reset.value,ctx)}
      end
      state.input=node(ctx,'WindowState',st,{input=state.input,plan=plan})
    elseif kind=='counted_loop' then
      local plan=lower_loop(st,ctx)
      plan.output_count=#st.outputs
      local loop=node(ctx,'CountedLoop',st,{input=state.input,plan=plan})
      state.input=loop
      for _,event in ipairs(st.outputs) do
        local rows=node(ctx,'LoopRows',event,{input=loop,site=event.site,columns=copy(event.columns)})
        emit(ctx,rows,step,event,lookup_targets(step,event.targets))
      end
    elseif kind=='subset_if' then
      state.input=node(ctx,'Filter',st,{input=state.input,
        condition=lower_expr(st.test,ctx),phase='execution_subset'})
    elseif kind=='delete' then
      state.input=node(ctx,'Filter',st,{input=state.input,
        condition={kind='literal',value=false,type={kind='boolean'},origin=origin(st)},
        phase='execution_delete'})
    elseif kind=='if' then
      local test=lower_expr(st.test,ctx)
      local branch=node(ctx,'Branch',st,{input=state.input,test=test})
      local then_state={input=node(ctx,'BranchArm',st,{input=branch,arm='then'})}
      local else_state={input=node(ctx,'BranchArm',st,{input=branch,arm='else'})}
      lower_statements(st.then_body or {},then_state,ctx,step)
      lower_statements(st.else_body or {},else_state,ctx,step)
      -- Explicit side-effecting OUTPUTs stay attached to the branch arm.
      -- Phi bindings must be resolved by semantic analysis, not guessed here.
      if not st.merge_versions then
        assert(#(st.then_body or {})==0 and #(st.else_body or {})==0,
          'conditional statement requires validated merge_versions at join')
      end
      verified(ctx,st,'conditional control-flow join')
      state.input=node(ctx,'BranchJoin',st,{then_input=then_state.input,
        else_input=else_state.input,merge_versions=copy(st.merge_versions)})
    elseif kind=='output' then
      emit(ctx,state.input,step,st,lookup_targets(step,st.targets),st.guard and lower_expr(st.guard,ctx) or state.guard)
    elseif kind=='retain' or kind=='sum_statement' or kind=='lag' or
           kind=='first_last' or kind=='stateful' then
      verified(ctx,st,'stateful '..kind)
      local p=assert(st.state_plan,'validator must supply state_plan for '..kind)
      assert(p.order and p.order.keys and #p.order.keys>0,
        'state plan must have genuine observation order')
      assert(p.frame or p.kind=='group_flag' or p.kind=='queue',
        'state plan missing frame/queue/group semantics')
      local ir_kind=p.kind=='group_flag' and 'GroupFlag' or
        p.kind=='queue' and 'QueueState' or 'WindowState'
      state.input=node(ctx,ir_kind,st,{input=state.input,plan=copy(p)})
    elseif kind=='metadata' then
      -- Attributes applied at compile time; final projection retains them.
    else
      append(ctx,diagnostic('IR-001','Unlowerable validated statement: '..tostring(kind),st.span))
    end
  end
end
local function validate_entry(ctx)
  assert(ctx.validation and ctx.validation.ok==true,
    'lowering requires validation.ok = true; refusing unvalidated IR')
end
function M.lower_data_step(step,ctx)
  assert(ctx, 'direct lowering requires a context carrying validation')
  validate_entry(ctx)
  assert(step.kind=='data_step' and step.span,'expected analyzed data_step with span')
  assert(step.output_targets,'DATA step must resolve output_targets')
  -- Helper identity/version tracking is scoped to a DATA step.  The program
  -- aggregate list must never cause a later output to lose a user column.
  ctx.active_internals={}
  ctx.internal_names={}
  ctx.internal_versions={}
  reserve_user_columns(ctx,step)
  for _,helper in ipairs(ordered_values(step.internal_columns)) do
    register_helper(ctx,helper)
  end
  register_annotated_helpers(ctx,step)
  local start_roots=#ctx.roots
  local graph=scan_inputs(step,ctx)
  if step.reference_id then
    graph=node(ctx,'ReferenceId',step.reference_id,{input=graph,target=copy(step.reference_id.target),volatile=true})
  elseif step.iteration then
    local iteration=step.iteration
    graph=node(ctx,'WindowState',iteration,{input=graph,plan={kind='iteration_number',
      order=copy(iteration.order),target=copy(iteration.target)}})
  end
  if step.end_of_input then
    local flag=step.end_of_input
    graph=node(ctx,'WindowState',flag,{input=graph,plan={kind='end_of_input',
      order=copy(flag.order),target=copy(flag.target)}})
  end
  if step.by_plan and #step.by_plan.flags>0 then
    local by=step.by_plan
    graph=node(ctx,'GroupFlag',by,{input=graph,plan={kind='by_prefix',order=copy(by.order),
      prefix=copy(by.prefix),flags=copy(by.flags),notsorted=by.notsorted,sorted=by.sorted}})
  end
  if step.merge and step.merge.left_marker then
    local left=step.merge.left_marker
    local condition=lower_expr({kind='variable',name=left.name,version_id=left.version_id,
      type=left.type,span=step.span},ctx)
    graph=node(ctx,'Filter',step,{input=graph,condition=condition,phase='merge_left'})
  end
  local state={input=graph}
  lower_statements(step.statements or {},state,ctx,step)
  local explicit=false
  local function find_outputs(statements)
    for _,s in ipairs(statements or {}) do
      if s.kind=='output' or s.kind=='counted_loop' and #s.outputs>0 then explicit=true end
      if s.kind=='if' then find_outputs(s.then_body);find_outputs(s.else_body) end
    end
  end
  find_outputs(step.statements)
  if not explicit then emit(ctx,state.input,step,nil,step.output_targets) end
  local roots={};for i=start_roots+1,#ctx.roots do roots[#roots+1]=ctx.roots[i] end
  return I.lowered_node(ctx,'IRSubgraph',step,{source_kind='data_step',
    hash_lookup=step.hash_lookup,
    reference_id=step.reference_id and true, sequential_merge=step.merge and step.merge.sequential and true,warnings=copy(step.warnings),count_sources=copy(step.count_sources),
    roots=roots,internal_columns=copy(ctx.active_internals),output_schemas=copy(step.output_schemas)}),ctx.diagnostics
end
local proc_nodes={sort='Sort',means='Aggregate',freq='Aggregate',
  transpose='Pivot',procedure='Procedure',sql='RelationalQuery'}
function M.lower_proc(proc,ctx)
  assert(ctx, 'direct lowering requires a context carrying validation')
  validate_entry(ctx)
  assert(proc.kind=='proc' and proc.span,'expected analyzed PROC')
  local subtype=assert(proc.proc_kind,'proc_kind required'):lower()
  local ir_kind=proc_nodes[subtype]
  if not ir_kind then
    append(ctx,diagnostic('IR-002','PROC not supported: '..subtype,proc.span))
    return I.lowered_node(ctx,'IRSubgraph',proc,{source_kind='proc',roots={}}),ctx.diagnostics
  end
  assert(proc.plan,'PROC requires validated, SQL-neutral semantic plan')
  local input
  if proc.input then
    input=node(ctx,'Scan',proc.input,{dataset=assert(proc.input.name),
      columns=copy(proc.input.columns),order=copy(proc.input.order)})
  end
  local oper=node(ctx,ir_kind,proc,{input=input,plan=copy(proc.plan),
    procedure=subtype,macro_capture=proc.macro_capture,macro_capture_name=proc.macro_capture_name,macro=proc.macro,noprint=proc.noprint})
  local roots={}
  if proc.output_target then
    roots[1]=node(ctx,'Emit',proc,{input=oper,
      target={name=proc.output_target,properties=copy(proc.output_properties)},emission_point='procedure'})
    if subtype=='sort' and proc.plan.dupout then
      roots[2]=node(ctx,'Emit',proc,{input=oper,
        target=copy(proc.plan.dupout.target),emission_point='procedure'})
    end
  else roots[1]=oper end
  return I.lowered_node(ctx,'IRSubgraph',proc,{source_kind='proc',roots=roots,warnings=copy(proc.warnings),
    output_schemas=copy(proc.output_schemas)}),ctx.diagnostics
end
function M.lower_program(model,validation,opts)
  assert(type(model)=='table','semantic_model required')
  validation=validation or model.validation
  local ctx=new_context(opts,validation);validate_entry(ctx)
  -- Reserve every user spelling before allocating any generated helper. This
  -- also protects clients that read the legacy program-level helper-name list.
  for _,step in ipairs(ordered_values(assert(model.steps,'semantic model steps required'))) do
    if step.kind=='data_step' then reserve_user_columns(ctx,step) end
  end
  local subgraphs,logical_sorts={},{}
  for _,step in ipairs(ordered_values(assert(model.steps,'semantic model steps required'))) do
    local graph
    if step.kind=='data_step' then graph=M.lower_data_step(step,ctx)
    elseif step.kind=='proc' then
      -- Logical sorts have already supplied the order to later semantic plans.
      if step.logical_sort then
        -- Retain the source position for generated review comments without
        -- creating an executable operation or a duplicate table output.
        logical_sorts[#logical_sorts+1]={after=#subgraphs,line=step.span.start_line,message=step.plan.order_note}
      else graph=M.lower_proc(step,ctx) end
    else append(ctx,diagnostic('IR-003','Unknown model step: '..tostring(step.kind),step.span)) end
    if graph then
      graph.external_inputs=step.external_inputs
      subgraphs[#subgraphs+1]=graph
    end
  end
  local has_error=#ctx.diagnostics>0
  local result=I.lowered_node(ctx,'IRProgram',model,{subgraphs=subgraphs,nodes=ctx.nodes,lets=model.lets,macro_stubs=model.macro_stubs,
    internal_columns=copy(ctx.internals),validated=not has_error,logical_sorts=logical_sorts,
    authoritative=not has_error,missing_policy=ctx.opts.missing_policy or 'preserve'})
  if not has_error then
    local ok,message=I.validate(result)
    if not ok then
      append(ctx,diagnostic('IR-004','IR structural validation failed: '..message,
        model.span or (model.steps[1] and model.steps[1].span)))
      result.validated=false
      result.authoritative=false
    end
  end
  return result,ctx.diagnostics
end
function M.lower(model, context)
  if not model.validation or not model.validation.ok then
    return nil, {diagnostic('IR-VALIDATION','Lowering requires successful semantic analysis',model.span)}
  end
  return M.lower_program(model, model.validation, context.options)
end
return M
