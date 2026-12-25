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

--- Public façade for the sas2pyspark compiler.
--
-- Usage:
--   local sas2pyspark = require('sas2pyspark')
--   local ast, parse_diagnostics = sas2pyspark.parse('DATA t; SET s; RUN;')
--   local result = sas2pyspark.transpile('DATA t; SET s; x=a+1; RUN;', {
--     dialect = 'postgres', schema_provider = my_schema_provider
--   })
--   if result.ok then for _, statement in ipairs(result.sql.statements) do print(statement.sql) end end
--
-- Phase adapters are intentionally narrow. Each module is expected to export:
--   sas2pyspark.parser.grammar.parse(source, context) -> ast, diagnostics
--   sas2pyspark.semantic.analyze.analyze(ast, context) -> model, diagnostics
--   sas2pyspark.ir.lowering.lower(model, context) -> ir, diagnostics
--   sas2pyspark.ir.optimizer.optimize(ir, context) -> optimized_ir, diagnostics
--   sas2pyspark.transpilers.generate.emit(ir, context) -> bundle, diagnostics
--   sas2pyspark.dialects.registry.resolve(name, context) -> dialect, diagnostics
-- Modules may be overridden through the `modules` option for integration tests
-- or embedding. The façade does not itself implement SAS semantics.
--
-- Adapter contexts contain `options`, `diagnostics`, `dialect` (emission only),
-- and `report(diagnostic)`. Phase implementations must not mutate their input.

---@class Sas2PySparkDiagnostic
---@field code string
---@field severity 'error'|'warning'|'info'|'fatal'
---@field message string
---@field span? table
---@field notes? string[]
---@field hints? string[]

---@class Sas2PySparkOptions
---@field dialect? string @Registry key; default is explicitly 'postgres'.
---@field spark_schema? string @Map permanent libraries to this schema and temporary libraries to WORK.
---@field spark_profile? 'minio-delta'|'minio-hive'|'generic' @PySpark deployment profile.
---@field standalone? boolean @Copy the PySpark job's required functions and their dependencies into the script.
---@field fail_on_incomplete? boolean @Reject lossy substitutions, ignored session settings and unimplemented calls.
---@field allow_incomplete? ('mpmath'|'openpyxl')[] @Standalone package warnings allowed with fail_on_incomplete.
---@field spark_table_provider? 'parquet'|'iceberg' @Data source for Spark CTAS.
---@field spark_loop_strategy? 'fold'|'auto' @Enable independent loop expansion with auto.
---@field spark_fidelity? 'strict'|'idiomatic'
---@field spark_rounding? 'strict'|'idiomatic'
---@field spark_arithmetic? 'strict'|'idiomatic'
---@field spark_row_number? 'sequential'|'unique'
---@field spark_write_order? 'preserve'|'skip'
---@field spark_window_strategy? 'auto'|'single'|'distributed'
---@field spark_persist_reused? boolean
---@field spark_lazy_work? boolean @Keep one-level and WORK datasets in the job as DataFrames.
---@field spark_work_format? 'native'|'sas' @Trim returned WORK strings or keep SAS padding.
---@field spark_temporal_mode? 'native'|'sas' @Use Spark DATE/TIMESTAMP expressions or SAS numeric units (default).
---@field spark_timestamp_mode? 'ltz'|'ntz' @For native datetimes use session-local instants (default) or timezone-free clock fields.
---@field spark_step_functions? boolean @Extract eligible Delta transformations into functions instead of inline blocks.
---@field table_revision_generator? boolean @Collect the final permanent outputs into a revision for independent approval.
---@field revision_pipeline? string @Default pipeline identifier for generated jobs.
---@field spark_native_inputs? boolean @Enforce declared input columns and trust physical types.
---@field retain_macros? boolean @Include executed %LET values in Python output.
---@field batch_date? string @Pin the calendar date for macro expansion (YYYY-MM-DD).
---@field include_resolver? fun(path:string, parent:string|nil): string|nil, string|nil @Return included source and canonical ID, or nil and a diagnostic.
---@field spark_code_style? 'raw'|'clean' @Select compact Spark emission and readable layout.
---@field spark_datalines_uri? string @Runtime directory for emitted DATALINES CSV artifacts.
---@field spark_stage_run_id? string @Unique run ID for shared Spark MERGE staging.
---@field spark_output_policy? 'create'|'replace' @Replace requires an Iceberg catalog.
---@field strict? boolean
---@field missing_policy? 'preserve'|'collapse'
---@field schema_provider? function|table
---@field expected_schema? table @Expected SAS descriptors for the complete set of outputs.
---@field observation_order? function|table @Trusted source-order metadata, never inferred.
---@field transpose_domains? table @Ordered ID value/name pairs for PROC TRANSPOSE.
---@field check_merge_uniqueness? boolean @Validate unproven Spark MERGE right keys during SQL execution.
---@field support_level_max? integer
---@field preserve_source_names? boolean
---@field best_effort? boolean @Debug-only output after prior errors; never authoritative.
---@field stop_after? 'parse'|'analyze'|'lower'|'optimize'|'emit'
---@field on_phase? fun(event:table) @Optional timing/lifecycle callback.
---@field clock? fun():number @Optional monotonic timer.
---@field modules? table @Optional phase adapters; mostly for tests/embedding.

---@class Sas2PySparkSqlBundle
---@field statements table[] @Each entry contains a SQL string and optional output metadata.
---@field authoritative boolean
---@field dialect string
---@field output_manifest? table @Spark output tables with SAS descriptors and physical types.
---@field python? string @Executable PySpark source for dialect='pyspark'.
---@field macro_stubs? table[] @Unimplemented calls in expansion order. These jobs require manual review.
---@field datalines_files? table[] @CSV artifacts with name, content, runtime path, and source span.

---@class Sas2PySparkCompileResult
---@field ast? table
---@field semantic? table
---@field ir? table
---@field optimized_ir? table
---@field sql? Sas2PySparkSqlBundle
---@field diagnostics Sas2PySparkDiagnostic[]
---@field ok boolean
---@field metadata table @Effective dialect, policy, reached phase and completion status.

local M = {}
M.verify_schema = require('sas2pyspark.schema').verify
local Compiler = {}
Compiler.__index = Compiler

local MODULES = {
  parse = { path = 'sas2pyspark.parser.grammar', method = 'parse' },
  analyze = { path = 'sas2pyspark.semantic.analyze', method = 'analyze' },
  lower = { path = 'sas2pyspark.ir.lowering', method = 'lower' },
  optimize = { path = 'sas2pyspark.ir.optimizer', method = 'optimize' },
  emit = { path = 'sas2pyspark.transpilers.generate', method = 'emit' },
  dialects = { path = 'sas2pyspark.dialects.registry', method = 'resolve' },
}
local PHASES = { 'parse', 'analyze', 'lower', 'optimize', 'emit' }
local SEVERITIES = { info = true, warning = true, error = true, fatal = true }
local OPTION_KEYS = {
  dialect=true, strict=true, missing_policy=true, schema_provider=true, expected_schema=true,
  observation_order=true, transpose_domains=true, check_merge_uniqueness=true, support_level_max=true, preserve_source_names=true,
  best_effort=true, stop_after=true, on_phase=true, clock=true, modules=true, include_resolver=true,
  locale=true, datestyle=true, yearcutoff=true, batch_date=true, spark_profile=true, spark_table_provider=true, spark_loop_strategy=true, spark_code_style=true,
  spark_schema=true, spark_fidelity=true, spark_rounding=true, spark_arithmetic=true, spark_write_order=true, spark_row_number=true,
  spark_native_inputs=true, spark_lazy_work=true, retain_macros=true, spark_datalines_uri=true, standalone=true,
  spark_window_strategy=true, spark_persist_reused=true, spark_notebook=true,
  table_revision_generator=true, revision_pipeline=true,
  spark_work_format=true, spark_step_functions=true, spark_temporal_mode=true, spark_timestamp_mode=true,
  spark_stage_run_id=true, spark_output_policy=true, fail_on_incomplete=true, allow_incomplete=true,
}
local standalone_exceptions={
  mpmath='SEM-STANDALONE-MPMATH', openpyxl='SEM-STANDALONE-OPENPYXL',
}
local DEFAULTS = {
  dialect='postgres', strict=true, missing_policy='preserve',
  support_level_max=2, preserve_source_names=true, best_effort=false, check_merge_uniqueness=false,
  stop_after='emit',
}

local function copy(t)
  local out = {}
  for k, v in pairs(t or {}) do out[k] = v end
  return out
end

local function normalize(base, overrides)
  assert(base == nil or type(base) == 'table', 'compiler options must be a table')
  assert(overrides == nil or type(overrides) == 'table', 'compiler options must be a table')
  local options = copy(DEFAULTS)
  for _, src in ipairs({ base or {}, overrides or {} }) do
    for key, val in pairs(src) do
      assert(OPTION_KEYS[key], 'unknown compiler option: ' .. tostring(key))
      options[key] = val
    end
  end
  assert(not options.locale or require('sas2pyspark.dialects.format_registry').locales[options.locale],'unsupported NLMNY locale')
  assert(not options.datestyle or ({MDY=true,DMY=true,YMD=true})[options.datestyle],'invalid datestyle')
  assert(not options.yearcutoff or math.type(options.yearcutoff)=='integer' and options.yearcutoff>=1000 and options.yearcutoff<=9900,'invalid yearcutoff')
  assert(options.batch_date==nil or require('sas2pyspark.lexer.literals').iso_date_to_days(options.batch_date),
    'invalid batch_date (expected a valid YYYY-MM-DD)')
  assert(type(options.dialect) == 'string' and options.dialect ~= '', 'dialect must be a nonempty string')
  assert(not options.include_resolver or type(options.include_resolver)=='function','include_resolver must be a function')
  assert(options.standalone==nil or type(options.standalone)=='boolean','standalone must be boolean')
  assert(not options.standalone or options.dialect=='pyspark','standalone requires PySpark')
  assert(options.fail_on_incomplete==nil or type(options.fail_on_incomplete)=='boolean'
    and (not options.fail_on_incomplete or options.dialect=='pyspark'),'fail_on_incomplete requires PySpark')
  if options.allow_incomplete~=nil then
    assert(options.standalone and options.fail_on_incomplete,
      'allow_incomplete requires standalone and fail_on_incomplete')
    local names=options.allow_incomplete
    assert(type(names)=='table' and #names>0,'allow_incomplete must be a nonempty list')
    local seen,count={},0
    for i,name in pairs(names) do
      assert(math.type(i)=='integer' and i>=1 and i<=#names,'allow_incomplete must be a list')
      assert(standalone_exceptions[name],'allow_incomplete accepts only mpmath and openpyxl')
      assert(not seen[name],'duplicate allow_incomplete entry: '..name)
      seen[name]=true
      count=count+1
    end
    assert(count==#names,'allow_incomplete must be a list')
  end
  if options.spark_schema~=nil then
    local schema=options.spark_schema
    assert(options.dialect=='pyspark','spark_schema requires PySpark')
    assert(type(schema)=='string' and schema:match('^[a-zA-Z_][a-zA-Z_0-9]*$')
      and schema:lower()~='work' and schema:lower()~='temp',
      'spark_schema requires a single permanent schema name other than WORK or TEMP')
  end
  assert(options.spark_timestamp_mode==nil or options.spark_temporal_mode=='native' and
    (options.spark_timestamp_mode=='ntz' or options.spark_timestamp_mode=='ltz'),
    'spark_timestamp_mode requires spark_temporal_mode native and ntz or ltz')
  if options.spark_temporal_mode~=nil then
    assert(options.dialect=='pyspark' and (options.spark_temporal_mode=='native' or options.spark_temporal_mode=='sas'),
      'spark_temporal_mode requires PySpark and native or sas')
    if options.spark_temporal_mode=='native' then
      options.spark_fidelity=options.spark_fidelity or 'idiomatic'
      assert(options.spark_fidelity=='idiomatic','spark_temporal_mode native requires idiomatic PySpark')
    end
  end
  if options.table_revision_generator then
    assert(options.table_revision_generator==true and options.dialect=='pyspark' and not options.standalone
      and (not options.spark_profile or options.spark_profile=='minio-delta') and not options.spark_output_policy,
      'table_revision_generator requires non-standalone PySpark with the minio-delta profile')
    options.spark_lazy_work=true
  end
  assert(options.revision_pipeline==nil or options.table_revision_generator and
    type(options.revision_pipeline)=='string' and options.revision_pipeline:match('^[a-z_][a-z0-9_]*$'),
    'revision_pipeline requires table_revision_generator and a lowercase pipeline identifier')
  assert(options.spark_work_format==nil or options.spark_lazy_work and
    (options.spark_work_format=='native' or options.spark_work_format=='sas'),
    'spark_work_format requires spark_lazy_work and native or sas')
  if options.spark_lazy_work then
    assert(options.spark_lazy_work==true and options.dialect=='pyspark' and
      (not options.spark_profile or options.spark_profile=='generic' or options.spark_profile=='minio-delta'),
      'spark_lazy_work requires PySpark generic or minio-delta')
    options.spark_profile='minio-delta'
    options.spark_fidelity=options.spark_fidelity or 'idiomatic'
    assert(options.spark_fidelity=='idiomatic','spark_lazy_work requires idiomatic PySpark')
  end
  assert(not options.spark_persist_reused or options.spark_persist_reused==true and options.spark_lazy_work,
    'spark_persist_reused requires spark_lazy_work')
  if options.spark_window_strategy~=nil then
    local strategy=options.spark_window_strategy
    assert(options.dialect=='pyspark' and options.spark_fidelity=='idiomatic' and
      (strategy=='auto' or strategy=='single' or strategy=='distributed'),
      'spark_window_strategy requires idiomatic PySpark and auto, single or distributed')
  end
  if options.spark_row_number~=nil then
    assert(options.dialect=='pyspark' and options.spark_fidelity=='idiomatic' and
      (options.spark_row_number=='sequential' or options.spark_row_number=='unique'),
      'spark_row_number requires idiomatic PySpark and sequential or unique')
  end
  if options.spark_native_inputs then
    assert(options.spark_native_inputs==true and options.spark_fidelity=='idiomatic',
      'spark_native_inputs requires idiomatic PySpark')
  end
  if options.retain_macros then
    assert(options.dialect=='pyspark','retain_macros requires PySpark')
  end
  if options.spark_fidelity or options.spark_rounding or options.spark_arithmetic or options.spark_write_order then
    assert(options.dialect=='pyspark','Spark fidelity options require PySpark')
    for _,key in ipairs({'spark_fidelity','spark_rounding','spark_arithmetic'}) do
      local mode=options[key]
      assert(mode==nil or mode=='strict' or mode=='idiomatic','invalid '..key)
    end
    local order=options.spark_write_order
    assert(order==nil or order=='preserve' or order=='skip','invalid spark_write_order')
    local mode=options.spark_fidelity or 'strict'
    if mode=='idiomatic' and options.spark_native_inputs==nil then options.spark_native_inputs=true end
    options.spark_rounding=options.spark_rounding or mode
    options.spark_arithmetic=options.spark_arithmetic or mode
    options.spark_write_order=order or (mode=='idiomatic' and 'skip' or 'preserve')
    if mode=='idiomatic' or options.spark_rounding=='idiomatic' or options.spark_arithmetic=='idiomatic' then
      assert(options.spark_code_style~='raw','idiomatic PySpark requires clean code style')
      options.spark_code_style='clean'
      options.native_columns=true
    end
  end
  assert(options.spark_profile==nil or options.spark_profile=='generic' or
    options.spark_profile=='minio-hive' or options.spark_profile=='minio-delta',
    'invalid spark_profile')
  if options.spark_profile=='minio-hive' or options.spark_profile=='minio-delta' then
    assert(options.dialect=='pyspark' and options.spark_table_provider~='iceberg' and not options.spark_stage_run_id,
      options.spark_profile..' requires PySpark without Iceberg or persistent MERGE staging')
    assert(options.spark_profile~='minio-delta' or options.spark_table_provider==nil,
      'minio-delta selects its own storage provider')
    options.spark_code_style=options.spark_code_style or 'clean'
  end
  assert(options.spark_step_functions==nil or type(options.spark_step_functions)=='boolean' and
    (not options.spark_step_functions or options.spark_profile=='minio-delta' and options.spark_code_style=='clean'),
    'spark_step_functions requires clean PySpark Delta output')
  assert(options.spark_table_provider == nil or options.spark_table_provider == 'parquet'
    or options.spark_table_provider == 'iceberg', 'invalid spark_table_provider')
  assert(options.spark_loop_strategy == nil or options.spark_loop_strategy == 'fold'
    or options.spark_loop_strategy == 'auto', 'invalid spark_loop_strategy')
  assert(options.spark_code_style == nil or options.spark_code_style == 'raw'
    or options.spark_code_style == 'clean', 'invalid spark_code_style')
  assert(options.spark_datalines_uri == nil or (type(options.spark_datalines_uri)=='string' and
    options.spark_datalines_uri:find('%S') and not options.spark_datalines_uri:find('[%z\r\n]')),
    'invalid spark_datalines_uri')
  assert(options.spark_stage_run_id == nil or (type(options.spark_stage_run_id)=='string' and
    #options.spark_stage_run_id<=40 and options.spark_stage_run_id:match('^[a-zA-Z0-9_]+$')),
    'spark_stage_run_id must contain 1-40 ASCII letters, digits or underscores')
  assert(options.spark_output_policy == nil or options.spark_output_policy == 'create'
    or options.spark_output_policy == 'replace', 'invalid spark_output_policy')
  assert(options.spark_output_policy ~= 'replace' or
    (options.spark_table_provider=='iceberg' and (options.dialect=='spark' or options.dialect=='pyspark')),
    'spark_output_policy replace requires a Spark target with the Iceberg table provider')
  assert(type(options.strict) == 'boolean', 'strict must be boolean')
  assert(options.transpose_domains==nil or type(options.transpose_domains)=='table', 'transpose_domains must be a table')
  assert(options.expected_schema == nil or type(options.expected_schema) == 'table',
    'expected_schema must be a table')
  assert(options.missing_policy == 'preserve' or options.missing_policy == 'collapse', 'invalid missing_policy')
  for _, key in ipairs({ 'preserve_source_names', 'best_effort', 'check_merge_uniqueness' }) do
    assert(type(options[key]) == 'boolean', key .. ' must be boolean')
  end
  assert(type(options.support_level_max) == 'number' and options.support_level_max % 1 == 0
    and options.support_level_max >= 1 and options.support_level_max <= 3, 'support_level_max must be 1..3')
  for _, key in ipairs({ 'schema_provider', 'observation_order' }) do
    local v = options[key]
    assert(v == nil or type(v) == 'table' or type(v) == 'function', key .. ' must be a table or function')
  end
  for _, key in ipairs({ 'on_phase', 'clock' }) do
    assert(options[key] == nil or type(options[key]) == 'function', key .. ' must be a function')
  end
  assert(options.modules == nil or type(options.modules) == 'table', 'modules must be a table')
  local valid_stop = false
  for _, phase in ipairs(PHASES) do if options.stop_after == phase then valid_stop = true end end
  assert(valid_stop, 'invalid stop_after phase')
  return options
end

local function new_bag()
  return { entries = {}, sequence = 0 }
end

local function report(bag, d)
  assert(type(d) == 'table' and type(d.code) == 'string' and type(d.message) == 'string'
    and SEVERITIES[d.severity], 'phase returned malformed diagnostic')
  bag.sequence = bag.sequence + 1
  bag.entries[#bag.entries + 1] = { item = d, index = bag.sequence }
end

local function append_diagnostics(bag, diagnostics)
  if diagnostics == nil then return end
  assert(type(diagnostics) == 'table', 'diagnostics must be a list')
  for _, d in ipairs(diagnostics) do report(bag, d) end
end

local function sorted(bag)
  local list = copy(bag.entries)
  table.sort(list, function(a, b)
    local sa, sb = a.item.span or {}, b.item.span or {}
    local oa, ob = sa.start_offset, sb.start_offset
    if type(oa) ~= 'number' then oa = math.huge end
    if type(ob) ~= 'number' then ob = math.huge end
    if oa ~= ob then return oa < ob end
    local la, lb = sa.start_line or math.huge, sb.start_line or math.huge
    if la ~= lb then return la < lb end
    local ca, cb = sa.start_col or math.huge, sb.start_col or math.huge
    if ca ~= cb then return ca < cb end
    return a.index < b.index
  end)
  local result = {}
  for i, entry in ipairs(list) do result[i] = entry.item end
  return result
end

local function has_errors(bag)
  for _, entry in ipairs(bag.entries) do
    local s = entry.item.severity
    if s == 'error' or s == 'fatal' then return true end
  end
  return false
end

local function adapter(options, name)
  local override = options.modules and options.modules[name]
  if override then return override end
  -- Missing compiler components are integration errors, not fake-success phases.
  return require(MODULES[name].path)
end

local function run_phase(name, value, options, bag)
  local mod = adapter(options, name)
  local fn = type(mod) == 'function' and mod or mod and mod[MODULES[name].method]
  assert(type(fn) == 'function', 'missing ' .. name .. ' adapter method')
  local context = {
    options = options,
    diagnostics = bag,
    report = function(d) report(bag, d) end,
  }
  if name == 'emit' then
    local registry = adapter(options, 'dialects')
    local resolve = type(registry) == 'function' and registry or registry and registry.resolve
    assert(type(resolve) == 'function', 'dialect registry must expose resolve')
    local dialect, diags = resolve(options.dialect, context)
    append_diagnostics(bag, diags)
    if not dialect or has_errors(bag) and not options.best_effort then return nil end
    context.dialect = dialect
  end
  local started = options.clock and options.clock() or nil
  if options.on_phase then options.on_phase({ phase=name, event='start' }) end
  local default = not (options.modules and options.modules[name])
  local argument = default and (name == 'parse' or name == 'optimize') and options or context
  local output, diagnostics = fn(value, argument)
  append_diagnostics(bag, diagnostics)
  if options.on_phase then
    local elapsed = started and options.clock and (options.clock() - started) or nil
    options.on_phase({ phase=name, event='finish', elapsed=elapsed, has_errors=has_errors(bag) })
  end
  return output
end

-- The deployment check is deliberately narrower than warnings-as-errors.
-- Keep performance advisories and proven-at-execution checks nonblocking.
local incomplete_codes={
  ['MACRO-TODAY']=true,
  ['SAS-OPTIONS-IGNORED']=true, ['SAS-LIBNAME-IGNORED']=true, ['MACRO-STUB']=true,
  ['SEM-110']=true, ['SAS-APPEND-FORCE']=true, ['SEM-SET-TRUNCATION']=true,
}
for _,code in pairs(standalone_exceptions) do incomplete_codes[code]=true end

local function check_completeness(bundle, opts, bag)
  if opts.dialect~='pyspark' then return end
  -- Exceptions affect publication only. Keep every warning in the metadata
  -- and job header, including ones explicitly accepted by the caller.
  local allowed,seen,codes,blocking={},{},{},{}
  for _,name in ipairs(opts.allow_incomplete or {}) do allowed[standalone_exceptions[name]]=true end
  for _,d in ipairs(sorted(bag)) do
    if incomplete_codes[d.code] and not seen[d.code] then
      seen[d.code]=true
      codes[#codes+1]=d.code
      if opts.fail_on_incomplete and not allowed[d.code] then blocking[#blocking+1]=d.code end
    end
  end
  if #codes==0 then return end
  if #blocking>0 then
    report(bag,{code='PY-INCOMPLETE',severity='error',
      message='PySpark output blocked by --fail-on-incomplete. Review '..table.concat(blocking,', ')})
    return codes,blocking
  elseif bundle then
    bundle.incomplete_codes=codes
    if bundle.python then
      local summary=table.concat(codes,', ')
      local header='# WARNING PY-INCOMPLETE: review before deployment ('..summary..')\n'
      local first=bundle.python:match('^#![^\n]*\n') or ''
      bundle.python=first..header..bundle.python:sub(#first+1)
    end
  end
  return codes
end

local function finalize_sql(bundle, opts, bag)
  if not bundle then return nil end
  if has_errors(bag) and not opts.best_effort then return nil end
  assert(type(bundle)=='table' and type(bundle.statements)=='table', 'emitter must return SQL bundle')
  bundle.authoritative = not has_errors(bag) and not bundle.macro_stubs and not bundle.incomplete_codes
  bundle.dialect = opts.dialect
  return bundle
end

local function standalone(compiler, name, value, options)
  local opts = normalize(compiler._options, options)
  local bag = new_bag()
  local output = run_phase(name, value, opts, bag)
  if name == 'emit' then output = finalize_sql(output, opts, bag) end
  return output, sorted(bag)
end

for _, phase in ipairs(PHASES) do
  Compiler[phase] = function(self, value, options)
    return standalone(self, phase, value, options)
  end
  M[phase] = function(value, options)
    return standalone({ _options = {} }, phase, value, options)
  end
end

function Compiler:transpile(source, overrides)
  local options = normalize(self._options, overrides)
  assert(type(source) == 'string', 'SAS source must be a string')
  local bag = new_bag()
  local result = {
    diagnostics = {}, ok = false,
    metadata = {
      dialect=options.dialect, missing_policy=options.missing_policy,
      strict=options.strict, best_effort=options.best_effort,
      requested_stop=options.stop_after,
    },
  }
  local value = source
  local fields = { parse='ast', analyze='semantic', lower='ir', optimize='optimized_ir', emit='sql' }
  for _, phase in ipairs(PHASES) do
    if has_errors(bag) and (not options.best_effort or
        not (options.modules and options.modules[phase])) then break end
    value = run_phase(phase, value, options, bag)
    result[fields[phase]] = value
    result.metadata.last_phase = phase
    if value == nil then break end
    if phase == options.stop_after then break end
  end
  result.metadata.incomplete_codes,result.metadata.blocking_codes=check_completeness(result.sql,options,bag)
  if result.metadata.blocking_codes then result.sql=nil end
  result.sql = finalize_sql(result.sql, options, bag)
  result.diagnostics = sorted(bag)
  result.ok = not has_errors(bag) and result[fields[options.stop_after]] ~= nil
  result.metadata.completed = result[fields[options.stop_after]] ~= nil
  return result
end

---@param source string
---@param options? Sas2PySparkOptions
---@return Sas2PySparkCompileResult
function M.transpile(source, options)
  return Compiler.transpile({ _options = {} }, source, options)
end

---@param options? Sas2PySparkOptions
---@return table
function M.new(options)
  normalize(nil, options)
  return setmetatable({ _options = copy(options) }, Compiler)
end

return M
