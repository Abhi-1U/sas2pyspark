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

local compiler=require('sas2pyspark')
local grammar=require('sas2pyspark.parser.grammar')
local nodes=require('sas2pyspark.ast.nodes')
local schema={src={{name='x',type='numeric'},{name='id',type='numeric',semantic_kind='reference_id'},
  {name='s',type='character',length=6},{name='t',type='character',length=1}}}

local function compile(body,mode)
  return compiler.transpile('data result;set src;'..body..'run;',{
    dialect='pyspark',spark_fidelity=mode or 'idiomatic',spark_lazy_work=mode~='strict',
    schema_provider=schema})
end

local function generate(body,mode)
  local result=compile(body,mode)
  assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
  return result.sql.python
end

describe('SAS DATA step operators',function()
  it('parses powers and unary signs right-to-left, above multiplication',function()
    local ast,issues=grammar.parse('data result; y=-2**3**-4*5; z=x in (-1:5 7); run;')
    assert.same({},issues)
    assert.is_true(nodes.assert_node_shape(ast))
    local y=ast.units[1].statements[1].value
    assert.equal('*',y.operator)
    assert.equal('-',y.left.operator)
    local power=y.left.operand
    assert.equal('**',power.operator)
    assert.equal('**',power.right.operator)
    assert.equal('-',power.right.right.operator)
    assert.equal('InRange',ast.units[1].statements[2].value.values[1].tag)
  end)

  it('preserves missing results for overflowing and domain-invalid powers',function()
    local body='a=x**2;b=x**-1;c=(-2)**0.5;'
    assert.matches('SAS.finite(F.pow(',generate(body),1,true)
    local strict=generate(body,'strict')
    assert.matches('POWER(',strict,1,true)
    assert.matches('ABS(sas_result)',strict,1,true)
  end)

  it('lowers chained comparisons to an implied AND in both directions',function()
    for _,mode in ipairs{'idiomatic','strict'} do
      assert.equals(generate('if 0<=x and x<100 then q=1;',mode),
        generate('if 0<=x<100 then q=1;',mode))
      assert.equals(generate('if 100>x and x>=0 then q=1;',mode),
        generate('if 100 gt x ge 0 then q=1;',mode))
    end
  end)

  it('respects logical precedence and keeps ^= distinct from unary ^',function()
    local words=generate('if x ^= 0 and not missing(x) or x=1 then q=1;')
    assert.equals(words,generate('if x ^= 0 & ^missing(x) | x=1 then q=1;'))
    assert.equals(words,generate('if x ~= 0 & ~missing(x) ! x=1 then q=1;'))
    assert.equals(generate('if x not in (1:3) then q=1;'),generate('if x ^in (1:3) then q=1;'))
  end)

  it('uses startswith only when padding cannot affect the comparison',function()
    local job=generate([[a=s=:'AB'; b=t=:'AB'; c=s=:'A '; d=strip(s) in: ('A' 'B');]])
    assert.matches('.startswith("AB")',job,1,true)
    assert.matches('SAS.prefix_compare(SAS.char_pad(F.col("t")',job,1,true)
    assert.matches('SAS.prefix_compare(SAS.char_pad(F.col("s")',job,1,true)
    assert.matches('SAS.prefix_compare(SAS.strip(',job,1,true)
    assert.matches('SUBSTRING(p.a, 1, LEAST(',generate("if s ne:'AB' then q=1;",'strict'),1,true)
  end)

  it('keeps large integer ranges compact and separates fractional singleton entries',function()
    local job=generate('q=x in (-5:-1, 2:1000000, 7.5, -10);')
    assert.matches('SAS.intz(',job,1,true)
    assert.matches('.between(F.lit(2.0), F.lit(1000000.0))',job,1,true)
    assert.matches('.isin(7.5, -10.0)',job,1,true)
    assert.is_true(#job<5000)
    local body='if id in (9007199254740993:9007199254740997) then q=1;'
    assert.matches('.between(F.lit(9007199254740993), F.lit(9007199254740997))',generate(body),1,true)
    assert.matches('BETWEEN CAST(9007199254740993 AS BIGINT)',generate(body,'strict'),1,true)
  end)

  it('accepts inline conditional tests while retaining numeric IFN missing handling',function()
    local body=[[q=ifn(x>0,1,0,.); tag=ifc(x in(1:3),'yes','no'); raw=ifn(x,1,0,-77);]]
    local job=generate(body)
    assert.matches('col_q = F.when(',job,1,true)
    assert.matches('col_tag = F.when(',job,1,true)
    assert.matches('SAS.ifn(F.col("x")',job,1,true)
    assert.matches('CASE WHEN',generate(body,'strict'),1,true)
    assert.is_false(compile("q=ifn(x>0,'yes',0);").ok)
    assert.is_false(compile("q=ifc(x>0,'yes',0);").ok)
  end)

  it('preserves PROC SQL aggregates inside conditional arguments',function()
    local result=compiler.transpile([[proc sql;
      create table result as select ifn(1>0,1,0,sum(x)) as q from src;
    quit;]],{dialect='pyspark',schema_provider=schema})
    assert.is_true(result.ok)
    assert.matches('SUM(`x`)',result.sql.statements[1].sql,1,true)
  end)

  it('diagnoses malformed ranges, type mismatches, and unsafe repeated draws',function()
    for _,expr in ipairs{'x in (1:)', 'x in (1:2:3)', 'x in (3:2)', 'x in (1.5:2)',
        's in (1:3)', "x=:'A'", "0<rand('uniform')<1", "rand('uniform') in (1:2)"} do
      local result=compile('if '..expr..' then q=1;')
      assert.is_false(result.ok,expr)
      assert.is_truthy(result.diagnostics[1].code)
    end
  end)
end)
