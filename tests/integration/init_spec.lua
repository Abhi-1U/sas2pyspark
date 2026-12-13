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

-- Run from repository root: busted tests/integration/init_spec.lua
-- These are façade contract tests using deterministic in-memory phase adapters.
-- Replace adapters with real compiler modules for end-to-end golden tests.
local sas2pyspark = require('sas2pyspark')

local function fixture()
  local calls = {}
  local function step(name, f)
    return function(input, ctx)
      calls[#calls + 1] = name
      return f(input, ctx)
    end
  end
  local modules = {
    parse = { parse = step('parse', function(source, ctx)
      if source:find('%%LET') or source:find('&name', 1, true) then
        return { source=source }, {{ code='PAR-010', severity='error',
          message='SAS macro syntax is unsupported', span={start_offset=1} }}
      end
      return { kind='Program', source=source }, {}
    end) },
    analyze = { analyze = step('analyze', function(ast, ctx)
      if ast.source:find('RETAIN', 1, true) and not ctx.options.observation_order then
        return { ast=ast }, {{ code='SEM-201', severity='error',
          message='RETAIN needs trusted observation-order metadata', span={start_offset=5} }}
      end
      return { ast=ast, missing_policy=ctx.options.missing_policy }, {}
    end) },
    lower = { lower = step('lower', function(model)
      return { kind='ProgramIR', model=model }, {}
    end) },
    optimize = { optimize = step('optimize', function(ir)
      return { kind='OptimizedIR', original=ir }, {}
    end) },
    emit = { emit = step('emit', function(ir, ctx)
      return { statements={ { sql='CREATE TABLE result AS SELECT 1 AS x', output='result' } },
        source_ir=ir, adapter_dialect=ctx.dialect.name }, {}
    end) },
    dialects = { resolve = function(name)
      calls[#calls + 1] = 'resolve:' .. name
      return { name=name }, {}
    end },
  }
  return modules, calls
end

describe('sas2pyspark public facade', function()
  it('runs the entire pipeline and returns a structured SQL bundle', function()
    local modules, calls = fixture()
    local out = sas2pyspark.transpile('DATA result; SET source; x=a+1; RUN;', { modules=modules })
    assert.is_true(out.ok)
    assert.same({ 'parse','analyze','lower','optimize','resolve:postgres','emit' }, calls)
    assert.equals('Program', out.ast.kind)
    assert.equals('ProgramIR', out.ir.kind)
    assert.equals('OptimizedIR', out.optimized_ir.kind)
    assert.equals(1, #out.sql.statements)
    assert.is_true(out.sql.authoritative)
    assert.equals('postgres', out.metadata.dialect)
    assert.equals('postgres', out.sql.dialect)
  end)

  it('returns intermediate artifacts and does not invoke later phases', function()
    local modules, calls = fixture()
    local out = sas2pyspark.transpile('DATA result; RUN;', { modules=modules, stop_after='analyze' })
    assert.is_true(out.ok)
    assert.is_table(out.ast)
    assert.is_table(out.semantic)
    assert.is_nil(out.ir)
    assert.is_nil(out.sql)
    assert.same({ 'parse', 'analyze' }, calls)
    local ast, diagnostics = sas2pyspark.parse('DATA t; RUN;', { modules=modules })
    assert.equals('Program', ast.kind)
    assert.same({}, diagnostics)
  end)

  it('blocks SQL generation on unsupported macro syntax', function()
    local modules, calls = fixture()
    local out = sas2pyspark.transpile('%LET name=x; DATA t; RUN;', { modules=modules })
    assert.is_false(out.ok)
    assert.is_nil(out.sql)
    assert.equals('PAR-010', out.diagnostics[1].code)
    assert.same({ 'parse' }, calls)
  end)

  it('does not invent observation order for RETAIN', function()
    local modules, calls = fixture()
    local out = sas2pyspark.transpile('DATA t; RETAIN balance; SET s; RUN;', { modules=modules })
    assert.is_false(out.ok)
    assert.equals('SEM-201', out.diagnostics[1].code)
    assert.is_nil(out.ir)
    assert.same({ 'parse', 'analyze' }, calls)
  end)

  it('permits explicit debug output but never marks it authoritative', function()
    local modules = fixture()
    local out = sas2pyspark.transpile('DATA t; RETAIN balance; RUN;', {
      modules=modules, best_effort=true,
    })
    assert.is_false(out.ok)
    assert.is_table(out.sql)
    assert.is_false(out.sql.authoritative)
    assert.equals('SEM-201', out.diagnostics[1].code)
  end)

  it('isolates compiler instance configuration', function()
    local modules = fixture()
    local pg = sas2pyspark.new({ modules=modules, dialect='postgres', missing_policy='preserve' })
    local sf = sas2pyspark.new({ modules=modules, dialect='snowflake', missing_policy='collapse' })
    local a = pg:transpile('DATA t; RUN;')
    local b = sf:transpile('DATA t; RUN;')
    assert.equals('postgres', a.sql.adapter_dialect)
    assert.equals('snowflake', b.sql.adapter_dialect)
    assert.equals('preserve', a.semantic.missing_policy)
    assert.equals('collapse', b.semantic.missing_policy)
    assert.equals('postgres', pg:transpile('DATA t; RUN;').metadata.dialect)
  end)

  it('returns diagnostics in source order, preserving emission order on ties', function()
    local modules = fixture()
    modules.parse.parse = function()
      return { source='DATA t; RUN;' }, {
        { code='PAR-202', severity='warning', message='later', span={start_offset=20} },
        { code='PAR-101', severity='warning', message='earlier', span={start_offset=2} },
        { code='PAR-102', severity='warning', message='same offset', span={start_offset=2} },
      }
    end
    local out = sas2pyspark.transpile('DATA t; RUN;', { modules=modules, stop_after='parse' })
    assert.same({ 'PAR-101', 'PAR-102', 'PAR-202' }, {
      out.diagnostics[1].code, out.diagnostics[2].code, out.diagnostics[3].code,
    })
  end)

  it('exposes callbacks and rejects invalid options', function()
    local modules = fixture()
    local events = {}
    local ast, diags = sas2pyspark.parse('DATA t; RUN;', {
      modules=modules,
      clock=function() return 123 end,
      on_phase=function(event) events[#events + 1] = event end,
    })
    assert.is_table(ast)
    assert.same({}, diags)
    assert.equals('start', events[1].event)
    assert.equals('finish', events[2].event)
    assert.equals(0, events[2].elapsed)
    assert.has_error(function() sas2pyspark.new({ missing_policy='guess' }) end)
  end)
end)
