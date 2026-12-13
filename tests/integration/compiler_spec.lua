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

local compiler = require('sas2pyspark')
local nodes = require('sas2pyspark.ast.nodes')
local visitor = require('sas2pyspark.ast.visitor')
local schema = {['work.source']={
  {name='Amount',type='numeric'},
  {name='Gross Premium',type='numeric'},
  {name='Label',type='character',length=12},
}}
local function compile(source,opts)
  opts = opts or {}
  opts.schema_provider = opts.schema_provider or schema
  return compiler.transpile(source,opts)
end
local function success(r)
  local messages = {}
  for _,d in ipairs(r.diagnostics) do messages[#messages+1]=d.message end
  assert.is_true(r.ok,table.concat(messages,'\n'))
  return r.sql.statements
end
local function rejected(source,opts,code)
  local r=compile(source,opts)
  assert.is_false(r.ok)
  assert.is_nil(r.sql)
  for _,d in ipairs(r.diagnostics) do
    if d.severity=='error' and (code==nil or d.code==code) then
      assert.is_table(d.span)
      assert.is_true(d.span.start_offset>=1 and d.span.end_offset<=#source+1)
      return
    end
  end
  error('Expected located error '..tostring(code)..' for '..source)
end

describe('installed compiler phases',function()
  it('passes the same source through standalone phases and the facade',function()
    local source='data out; set source; x=Amount+1; y=x*2; x=x+1; run;'
    local opts={schema_provider=schema}
    local c=compiler.new(opts)
    local ast,ds=c:parse(source)
    assert.same({},ds)
    assert.is_true(nodes.assert_node_shape(ast))
    local assignments=0
    visitor.walk(ast,{enter_Assignment=function() assignments=assignments+1 end},{strict=true})
    assert.equals(3,assignments)
    local semantic=c:analyze(ast)
    local ir=c:lower(semantic)
    local optimized=c:optimize(ir)
    local bundle=c:emit(optimized)
    assert.same(success(c:transpile(source)),bundle.statements)
    local stmts=semantic.steps[1].statements
    assert.equals(stmts[1].target.version_id,stmts[2].expr.left.version_id)
    assert.equals(stmts[1].target.version_id,stmts[3].expr.left.version_id)
    assert.is_not_equal(stmts[1].target.version_id,stmts[3].target.version_id)
  end)

  it('resolves WHERE against input and subsetting IF against the updated PDV',function()
    local src='DATA T; SET source; amount=amount+2; WHERE amount>1; IF amount>4; RUN;'
    local r=compile(src,{missing_policy='collapse'})
    success(r)
    local step=r.semantic.steps[1]
    assert.equals(step.inputs[1].columns[1].version_id,step.inputs[1].where.left.version_id)
    assert.equals(step.statements[1].target.version_id,step.statements[2].test.left.version_id)
  end)

  it('reuses output schema and physical spelling across DATA and PROC SQL',function()
    local src="data FirstOut; set source; x='Gross Premium'n; keep x; run; "..
      "proc sql; create table Final as select X as answer from WORK.firstout; quit;"
    local r=compile(src)
    local out=success(r)
    assert.equals(2,#out)
    assert.equals('CREATE TABLE "Final" AS SELECT "x" AS "answer"\nFROM "FirstOut"',out[2].sql)
    assert.is_true(nodes.assert_node_shape(r.ast))
  end)

  it('preserves input spelling when normalizing output names',function()
    local sql=success(compile('data T;set source;run;',{preserve_source_names=false}))[1].sql
    assert.matches('"src"."Amount"',sql,1,true)
    assert.matches('AS "amount"',sql,1,true)
  end)

  it('preserves name literal escaping and embedded punctuation',function()
    local src=[[data out; 'Bob''s "amount"'n=0.5; y='Bob''s "amount"'n+1;run;]]
    local out=success(compile(src))
    assert.matches([[AS "Bob's ""amount"""]],out[1].sql,1,true)
  end)

  it('parses arithmetic precedence, comments and byte spans',function()
    local src="* don't swallow the next step;\r\ndata t;* don't;\r\nx=1+2*3;run;"
    local r=compile(src)
    success(r)
    local e=r.ast.units[1].statements[2].value
    assert.equals('+',e.operator)
    assert.equals('*',e.right.operator)
    assert.equals('2*3',src:sub(e.right.span.start_offset,e.right.span.end_offset-1))
    assert.equals(3,e.span.start_line)
    assert.equals(3,e.span.start_col)
  end)

  for _,fixture in ipairs{
    {'postgres','CREATE TABLE "t" AS','CAST(1 AS DOUBLE PRECISION)'},
    {'postgresql','CREATE TABLE "t" AS','CAST(1 AS DOUBLE PRECISION)'},
    {'sqlserver','INTO [t] FROM','CAST(1 AS FLOAT(53))'},
    {'snowflake','CREATE TABLE "t" AS','CAST(1 AS FLOAT)'},
    {'oracle','CREATE TABLE "t" AS','FROM DUAL'},
  } do
    it('emits the materialization syntax for '..fixture[1],function()
      local sql=success(compile('data t; x=1; run;',{dialect=fixture[1]}))[1].sql
      assert.matches(fixture[2],sql,1,true)
      assert.matches(fixture[3],sql,1,true)
    end)
  end

  it('discards earlier SQL when a later step fails during emission',function()
    local r=compile('data t;x=1;run;data u;set source;if Amount>1;run;')
    assert.equals('emit',r.metadata.last_phase)
    assert.is_false(r.ok)
    assert.is_nil(r.sql)
  end)

  it('keeps a PROC SQL lexer inside its own step',function()
    local src='proc sql; -- &ignored; quit;\nselect Amount from source; quit;\ndata x; Cost=3;run;'
    local out=success(compile(src))
    assert.equals(2,#out)
    assert.equals('SELECT "Amount" AS "Amount"\nFROM "source"',out[1].sql)
  end)

  it('returns located errors for malformed and macro-dependent source',function()
    for _,src in ipairs{'garbage;', '/* unterminated','%* macro comment;',
      '%let x; data t;x=1;run;', 'data t; x="&name";run;',
      'data t;x=;run;', 'data t;x=1+;run;', 'data t;x=1;',
      'proc sql;select Amount from source quit;', 'proc sql;select ()*x from source;quit;'} do
      rejected(src)
      rejected(src,{best_effort=true})
    end
    success(compile([[data t; x='&literal';run;]]))
  end)

  it('returns no partial SQL on unsupported constructs or absent schema',function()
    for _,src in ipairs{
      'data t; x=1; run; proc print;run;', 'data t;set absent;run;',
      'data t; set source(drop=Amount);run;', 'data t;set source;retain amount;run;',
      'data t;set source;amount+1;run;', 'data t;merge source source;by Amount;run;',
      'data a b;set source;run;', 'data t;x=unbound+1;run;',
      'data t;set source;where y>0;y=Amount;run;',
      'data t;x=1;run;data T;x=2;run;',
      'proc sql;select sum(Amount) from source;quit;',
    } do rejected(src) end
  end)

  it('distinguishes row-wise SUM from the stateful SAS sum statement',function()
    local r=compile('data t; x=sum(1,.,2); y=mean(1,x); run;',{missing_policy='collapse'})
    success(r)
    assert.equals('FunctionCall',r.ast.units[1].statements[1].value.tag)
    assert.equals('rowwise',r.semantic.steps[1].statements[1].expr.function_kind)
    rejected('data t; x+1;run;')
    rejected('data t; x=lag(1);run;',{},'FUNC-UNSUPPORTED')
  end)

  it('rejects wrapped hex integers and invalid identifier bytes',function()
    rejected('data t;x=0ffffffffffffffffx;run;',{},'SEM-NUMERIC')
    rejected("data t;'a\0b'n=1;run;",{},'SEM-NAME')
  end)

  it('requires an explicit lossy policy for special missing values',function()
    rejected('data t;x=.Z;run;',{},'SEM-291')
    rejected('data t;x=.Z;run;',{missing_policy='collapse'},'SEM-290')
    local r=compile('data t;x=.Z;run;',{missing_policy='collapse',strict=false})
    success(r)
    assert.equals('SEM-110',r.diagnostics[1].code)
    assert.matches('CAST(NULL AS DOUBLE PRECISION)',r.sql.statements[1].sql,1,true)
  end)

  it('reports schema provider errors and invalid metadata',function()
    for _,provider in ipairs{
      function() error('offline') end,
      function() return 3 end,
      function() return {{name='x',type='character'}} end,
      function() return {{name='x',type='numeric'},{name='X',type='numeric'}} end,
    } do rejected('data t;set source;run;',{schema_provider=provider}) end
  end)

  it('enforces the configured maximum support level',function()
    rejected('data t;x=1;run;',{support_level_max=1},'SEM-299')
  end)

  it('rejects unknown dialects without an invalid bundle',function()
    local r=compile('data t;x=1;run;',{dialect='absent'})
    assert.is_false(r.ok)
    assert.is_nil(r.sql)
    assert.equals('DIA-003',r.diagnostics[1].code)
  end)
end)
