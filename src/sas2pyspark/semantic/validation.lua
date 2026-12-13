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

--- Final semantic support gate for the SAS-to-SQL compiler.
-- Run after symbols/types/variables/missing/dependencies, before IR lowering.
--
-- Semantic-model contract (adapters should normalize upstream representations):
--   model.nodes or model.statements or model.ast.body: ordered AST nodes.
--   node.kind (or node.type), node.span, node.children/body/statements/then_body/else_body.
--   node.semantic (or node.analysis): proven facts, NOT unverified hints.
--   opts.observation_order = { stable=true, key="...", unique=true, source="metadata" }
--     (may also be supplied per node in node.semantic.observation_order).
--   dialect_caps = map of explicit booleans: window_functions, recursive_cte,
--     full_outer_join, dynamic_pivot, create_table_as, select_into,
--     multiple_statements, empty_string_distinct, sas_missing_semantics,
--     sql_remerge, and optionally functions = { function_name = true }.
--   Unknown kinds, missing evidence, and missing capabilities FAIL CLOSED.
--
-- Facts for stateful nodes:
--   merge: unique_by_keys=true, key_equality_proven=true,
--          sorted_inputs=true, input_order_preserved=true,
--          has_unmatched_rows=true/false (defaults to true).
--   lag/dif: unconditional=true, queue_scope_proven=true.
--   proc_transpose: id_domain={...} (nonempty) or dynamic_id_domain=true.
--   proc_sql: remerge=true, remerge_equivalent=true, remerge_plan_proven=true.
--   branching/multiple outputs: execution_guards_proven=true.
--   retained/sum: state_model_proven=true, reset_semantics_proven=true.
-- Facts may be placed in node.semantic, node.analysis, or directly on node.
-- The caller MUST NOT mark any fact proven without corresponding analysis.

local V = {}

local function lower(s) return type(s) == 'string' and s:lower() or '' end
local function norm(s)
  if type(s) ~= 'string' then return '' end
  return s:gsub('([a-z])([A-Z])', '%1_%2'):lower():gsub('[%s%-]+', '_')
end
local function fact(n, key)
  local s = n.semantic or n.analysis or {}
  if s[key] ~= nil then return s[key] end
  return n[key]
end
local function istrue(v) return v == true end
local function has_order(n, ctx)
  local o = fact(n, 'observation_order') or ctx.observation_order
  return type(o) == 'table' and o.stable == true and o.unique == true
    and type(o.key) == 'string' and o.key ~= ''
    and (o.source == 'metadata' or o.source == 'proven')
end
local function cap(ctx, key)
  return ctx.dialect_caps and ctx.dialect_caps[key] == true
end
local function list_nonempty(t) return type(t) == 'table' and next(t) ~= nil end
local function reason(code, message, extra)
  local r = { code=code, message=message, severity='error' }
  for k,v in pairs(extra or {}) do r[k]=v end
  return r
end
local function classify(n, ctx)
  ctx = ctx or {}
  local k = norm(n.kind or n.type)
  local reasons, required, transforms, assumptions = {}, {}, {}, {}
  local level = 1
  local function reject(code, message, hint)
    level=3
    reasons[#reasons+1]=reason(code, message, { hint=hint })
  end
  local function warn(code, message, hint)
    reasons[#reasons+1]=reason(code, message, { severity='warning', hint=hint })
  end
  local function require_cap(name, description)
    required[name]=true
    if not cap(ctx,name) then
      reject('DIA-001', 'Target dialect capability missing: '..(description or name)..' ('..name..')',
        'Select a dialect with '..name..' or provide a proven alternative lowering strategy.')
    end
  end
  local function structural(transform)
    if level < 2 then level=2 end
    transforms[transform]=true
  end
  local function ordered()
    if not has_order(n,ctx) then
      reject('SEM-101', 'Stable unique SAS observation order is missing or unproven',
        'Provide a metadata-backed order key with stable=true, unique=true, source="metadata".')
      return false
    end
    assumptions['proven_observation_order']=true
    return true
  end
  local function proven(key,code,description)
    if not istrue(fact(n,key)) then
      reject(code, description..' is missing or unproven', 'Supply a proof from semantic/dependency analysis: '..key..'=true.')
      return false
    end
    assumptions[key]=true
    return true
  end

  local direct = {
    program=true, data_step=true, proc_sql=true, select=true, proc_sort=true, proc_procedure=true,
    assignment=true, assign=true, literal=true, identifier=true, variable=true,
    binary_op=true, unary_op=true, expression=true, where=true, keep=true,
    drop=true, rename=true, length=true, format=true, informat=true,
    input=true, set=true, ['if']=true, ['else']=true, block=true,
    table=true, column=true, select_item=true, join=true, on=true,
    group_by=true, having=true, order_by=true, distinct=true,
    function_call=true, call=true, case=true, when=true, cast=true,
    limit=true, output_table=true, sql_query=true, sql_select=true,
  }
  if not direct[k] then
    local special = {
      retain=true, sum_statement=true, sum_stmt=true, lag=true, dif=true,
      merge=true, by=true, by_notsorted=true, first=true, last=true,
      first_by=true, last_by=true, automatic_n=true, _n_=true,
      output=true, explicit_output=true, do_loop=true,
      proc_transpose=true, proc_means=true, proc_freq=true,
      array=true, nodupkey=true, sql_remerge=true,
    }
    if not special[k] then
      reject('SEM-001', 'Unsupported or unrecognized SAS construct: '..(k ~= '' and k or '<missing kind>'))
    end
  end
  if fact(n,'macro_dependent') == true or k:find('macro',1,true) or k == 'include' then
    reject('SEM-002', 'Macro-dependent code is unsupported; macro expansion is outside the compiler scope')
  end
  if fact(n,'unsupported') == true then
    reject('SEM-003', 'Construct was flagged unsupported by an earlier semantic pass')
  end
  if fact(n,'unresolved_symbols') == true or fact(n,'unresolved_types') == true then
    reject('SEM-004', 'Unresolved symbols or variable types prevent safe translation')
  end

  if k == 'data_step' then
    if fact(n,'row_local') == false or fact(n,'sequential_assignments') == true then
      structural('sequential_assignment_stages')
      proven('assignment_versions_proven','SEM-201','SSA-like assignment/version ordering')
    end
    if fact(n,'requires_staging') == true then structural('ctes_or_staging') end
  elseif k == 'set' then
    if fact(n,'multiple_inputs') == true then
      structural('union_all_schema_alignment')
      proven('schema_alignment_proven','SEM-202','SET input schema alignment')
    end
  elseif k == 'if' then
    if fact(n,'has_side_effects') == true or fact(n,'multiple_outputs') == true then
      structural('guarded_control_flow')
      proven('execution_guards_proven','SEM-203','Control-flow execution guards')
    end
  elseif k == 'output' or k == 'explicit_output' then
    structural('explicit_output_projection')
    proven('execution_guards_proven','SEM-203','OUTPUT execution guards')
    if fact(n,'multiple_destinations') == true then
      structural('multiple_output_statements')
      require_cap('multiple_statements','multiple output statements')
    end
  elseif k == 'retain' or k == 'sum_statement' or k == 'sum_stmt' then
    structural(k == 'retain' and 'retained_state' or 'sum_statement_accumulator')
    ordered()
    proven('state_model_proven','SEM-210','PDV retained-state transition model')
    proven('reset_semantics_proven','SEM-211','PDV initialization/reset semantics')
    require_cap('window_functions','ordered window functions')
    if fact(n,'requires_recursive_state') == true then require_cap('recursive_cte','recursive state computation') end
  elseif k == 'lag' or k == 'dif' then
    structural('queue_to_window')
    ordered()
    if fact(n,'conditional') == true or fact(n,'unconditional') ~= true then
      reject('SEM-220','Conditional or unproven-unconditional SAS LAG/DIF queue cannot be replaced by SQL LAG',
        'Prove that this syntactic queue occurrence executes once for every relevant observation.')
    end
    proven('queue_scope_proven','SEM-221','LAG/DIF call-site queue scope')
    require_cap('window_functions','window LAG')
  elseif k == 'merge' then
    structural('unique_key_match_merge')
    if not list_nonempty(fact(n,'by_keys')) then
      reject('SEM-230','MERGE lacks verified BY key metadata')
    end
    proven('unique_by_keys','SEM-231','Unique BY keys on every MERGE input')
    proven('key_equality_proven','SEM-232','SAS-vs-SQL BY-key equality and missing-key semantics')
    proven('sorted_inputs','SEM-233','MERGE input BY ordering')
    proven('input_order_preserved','SEM-234','MERGE input observation-order preservation')
    if fact(n,'has_unmatched_rows') ~= false then require_cap('full_outer_join','FULL OUTER JOIN') end
    if fact(n,'requires_sequential_alignment') == true then
      reject('SEM-235','Sequential match-merge alignment is not proved equivalent to a relational join')
    end
  elseif k == 'by' or k == 'by_notsorted' or k == 'first' or k == 'last' or k == 'first_by' or k == 'last_by' then
    structural('by_group_boundaries')
    ordered()
    if k == 'by_notsorted' or fact(n,'notsorted') == true then
      structural('consecutive_run_grouping')
      proven('run_boundary_model_proven','SEM-240','BY NOTSORTED consecutive-run boundary model')
    else
      proven('by_order_proven','SEM-241','BY-group ordering and boundary semantics')
    end
    require_cap('window_functions','BY-group boundary windows')
  elseif k == 'automatic_n' or k == '_n_' then
    structural('observation_counter')
    ordered()
    require_cap('window_functions','ROW_NUMBER support')
  elseif k == 'proc_sort' and fact(n,'nodupkey') == true or k == 'nodupkey' then
    structural('first_row_per_key')
    ordered()
    require_cap('window_functions','deterministic NODUPKEY winner selection')
  elseif k == 'proc_transpose' then
    structural('transpose_pivot')
    local domain = fact(n,'id_domain')
    if list_nonempty(domain) then
      assumptions['known_transpose_id_domain']=true
      structural('static_pivot_conditional_aggregation')
    elseif fact(n,'dynamic_id_domain') == true then
      structural('dynamic_pivot')
      require_cap('dynamic_pivot','dynamic pivot for unknown TRANSPOSE ID domain')
      proven('dynamic_output_schema_supported','SEM-251','Dynamic TRANSPOSE output schema contract')
    else
      reject('SEM-250','PROC TRANSPOSE ID domain is unknown',
        'Provide the complete ID value domain, or a proven dynamic schema strategy.')
    end
    if fact(n,'requires_stable_order') == true then ordered() end
  elseif k == 'proc_means' or k == 'proc_freq' then
    structural('grouped_aggregate')
    proven('analytics_subset_proven','SEM-260','Supported PROC analytics and output-schema mapping')
  elseif k == 'do_loop' then
    if fact(n,'fixed_unroll_proven') == true then
      structural('fixed_loop_unroll')
    else
      reject('SEM-270','Complex or data-dependent DO loop lacks proven finite unrolling')
    end
  elseif k == 'array' then
    if fact(n,'static_array_proven') == true then structural('static_array_expansion')
    else reject('SEM-271','SAS array bounds or variable mapping are not statically proven') end
  end
  if k == 'proc_sql' or k == 'sql_query' or k == 'sql_select' or k == 'select' or k == 'sql_remerge' then
    if k == 'sql_remerge' or fact(n,'remerge') == true then
      structural('proc_sql_remerge')
      proven('remerge_equivalent','SEM-280','PROC SQL remerge row-to-aggregate semantics')
      proven('remerge_plan_proven','SEM-281','PROC SQL remerge IR plan')
      -- This is an IR lowering transformation, not a license to emit invalid GROUP BY SQL.
      if fact(n,'requires_window_remerge') == true then require_cap('window_functions','remerge window computation') end
    elseif fact(n,'remerge') == nil and fact(n,'aggregate_with_detail_columns') == true then
      reject('SEM-282','PROC SQL aggregate/detail-column query has unclassified remerge semantics')
    end
  end
  if fact(n,'requires_ctas') == true then
    structural('materialize_table')
    if cap(ctx,'create_table_as') then required.create_table_as=true
    elseif cap(ctx,'select_into') then required.select_into=true; transforms['select_into_materialization']=true
    else reject('DIA-002','No proven CTAS or SELECT INTO table materialization strategy') end
  end
  local fname = fact(n,'function_name')
  if (k == 'function_call' or k == 'call') and not fname
      and fact(n,'builtin_function_proven') ~= true then
    reject('FUNC-002','Function call has no proven SAS-to-dialect function mapping')
  end
  if fname then
    local functions = ctx.dialect_caps and ctx.dialect_caps.functions or {}
    if functions[lower(fname)] ~= true then
      reject('FUNC-001','Target dialect lacks a confirmed mapping for SAS function '..tostring(fname))
    end
  end
  if fact(n,'character_empty_string_sensitive') == true and not cap(ctx,'empty_string_distinct') then
    warn('DIA-010','Target dialect may collapse empty strings to NULL and change SAS character semantics',
      'Use a representation preserving blank/empty distinction or prove the expression insensitive.')
  end
  if fact(n,'special_missing_sensitive') == true and not cap(ctx,'sas_missing_semantics') then
    if ctx.missing_policy == 'collapse' then
      warn('SEM-290','Collapsing SAS special missing values loses ordering/equality distinctions')
    else
      reject('SEM-291','Missing-value comparison semantics require preserved special missing values')
    end
  end
  if fact(n,'lossy_missing') == true or fact(n,'missing_lossy') == true then
    if ctx.missing_policy == 'collapse' then
      warn('SEM-292','Configured missing-value collapse is lossy for this construct')
    else
      reject('SEM-293','Lossy missing-value conversion has no explicit collapse policy')
    end
  end
  if fact(n,'approximation') == true then
    warn('SEM-294','Semantic analysis reports an approximation')
  end
  if fact(n,'requires_capabilities') then
    for _,name in ipairs(fact(n,'requires_capabilities')) do require_cap(name) end
  end
  if fact(n,'requires_transformations') then
    for _,name in ipairs(fact(n,'requires_transformations')) do structural(name) end
  end
  if ctx.strict then
    for _,r in ipairs(reasons) do
      if r.severity == 'warning' then r.severity='error'; level=3 end
    end
  end
  return level, reasons, required, transforms, assumptions
end

--- Classify a single AST node based on *proven* semantic facts.
-- @return integer level, table reasons
function V.classify_node(node, context)
  assert(type(node) == 'table', 'classify_node expects an AST node table')
  local level, reasons = classify(node, context)
  return level, reasons
end

local child_fields = {'body','statements','children','then_body','else_body','else_branch',
  'condition','expression','expressions','args','arguments','query','queries','select',
  'items','from','where','having','group_by','order_by','left','right','value'}
local function visit(root, fn)
  local seen = {}
  local function walk(n, path)
    if type(n) ~= 'table' then return end
    if seen[n] then return end
    if n.kind or n.type then
      seen[n]=true
      fn(n,path)
      for _,field in ipairs(child_fields) do
        local v=n[field]
        if type(v)=='table' then
          if v.kind or v.type then walk(v,path..'.'..field)
          else
            for i,child in ipairs(v) do walk(child,path..'.'..field..'['..i..']') end
          end
        end
      end
    else
      for i,child in ipairs(n) do walk(child,path..'['..i..']') end
    end
  end
  walk(root,'root')
end
local function sorted_keys(set)
  local out={}
  for k,v in pairs(set) do if v then out[#out+1]=k end end
  table.sort(out)
  return out
end

--- @return table ValidationResult, table Diagnostic[]
function V.validate_program(semantic_model, opts, dialect_caps)
  assert(type(semantic_model)=='table','semantic_model must be a table')
  opts=opts or {}
  dialect_caps=dialect_caps or {}
  local ctx = { strict=opts.strict == true, missing_policy=opts.missing_policy or 'preserve',
    observation_order=opts.observation_order or semantic_model.observation_order,
    dialect_caps=dialect_caps }
  local result={ok=true, support_level=1, node_levels={}, required_capabilities={},
    required_transformations={}, assumptions={}}
  local diagnostics, caps, transformations, assumptions = {}, {}, {}, {}
  local root = semantic_model.nodes or semantic_model.statements or semantic_model.ast
    or semantic_model.program or semantic_model
  local count=0
  visit(root,function(node,path)
    count=count+1
    local level, reasons, req, trans, ass=classify(node,ctx)
    result.support_level=math.max(result.support_level,level)
    result.node_levels[path]={level=level,kind=node.kind or node.type,span=node.span,
      required_transformations=sorted_keys(trans),required_capabilities=sorted_keys(req)}
    for key in pairs(req) do caps[key]=true end
    for key in pairs(trans) do transformations[key]=true end
    for key in pairs(ass) do assumptions[key]=true end
    for _,r in ipairs(reasons) do
      local d={code=r.code,severity=r.severity,message=r.message,span=node.span,
        notes={},hints=r.hint and {r.hint} or {}}
      diagnostics[#diagnostics+1]=d
      if d.severity=='error' then result.ok=false end
    end
  end)
  if count==0 then
    result.ok=false; result.support_level=3
    diagnostics[#diagnostics+1]={code='SEM-000',severity='error',
      message='No typed AST nodes found in semantic model',span=semantic_model.span,notes={},hints={}}
  end
  if opts.support_level_max and result.support_level > opts.support_level_max then
    result.ok=false
    diagnostics[#diagnostics+1]={code='SEM-299',severity='error',
      message='Program support level exceeds configured maximum '..tostring(opts.support_level_max),
      span=semantic_model.span,notes={},hints={}}
  end
  result.required_capabilities=sorted_keys(caps)
  result.required_transformations=sorted_keys(transformations)
  result.assumptions=sorted_keys(assumptions)
  if result.support_level==3 then result.ok=false end
  return result, diagnostics
end
return V
