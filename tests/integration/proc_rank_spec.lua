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

describe('Spark-Delta PROC RANK',function()
  local function compile(header,body,tail,fidelity)
    return compiler.transpile('proc rank data=src out=ranked '..header..'; '..body..' run; '..(tail or ''),{
      dialect='pyspark',spark_profile='minio-delta',spark_fidelity=fidelity,
      schema_provider={src={{name='id',type='numeric'},{name='team',type='character',length=6},
        {name='score',type='numeric'},{name='other',type='numeric'}}}})
  end
  it('preserves source columns and resolves multiple outputs downstream',function()
    local r=compile('groups=10 descending','by team; var score other; ranks decile decile2;',
      'proc sql; select team, score, other, decile, decile2 from ranked; quit;')
    assert.is_true(r.ok)
    local sql=r.sql.statements[1].sql
    for _,part in ipairs{'PARTITION BY','RTRIM','DESC NULLS LAST','RANK()', 'COUNT(', 'FLOOR(', '10D'} do
      assert.matches(part,sql,1,true)
    end
    assert.is_nil(sql:find('NTILE',1,true))
    assert.is_nil(r.sql.python:find('sasrt_',1,true))
  end)
  it('handles the default tie rules for fractional and ordinary ranks',function()
    for _,method in ipairs{'percent','fraction','nplus1'} do
      local result=compile(method,'var score;')
      assert.is_true(result.ok)
      local sql=result.sql.statements[1].sql
      assert.matches('RANGE BETWEEN',sql,1,true)
      assert.is_nil(sql:find('RANK()',1,true))
    end
    local avg=compile('','var score;').sql.statements[1].sql
    assert.matches('RANK()',avg,1,true)
    assert.matches('RANGE BETWEEN',avg,1,true)
  end)
  it('uses the maximum dense rank as the distinct denominator',function()
    local r=compile('ties=dense fraction','by descending team; var score; ranks r;')
    assert.is_true(r.ok)
    local sql=r.sql.statements[1].sql
    assert.matches('DENSE_RANK()',sql,1,true)
    assert.matches('MAX(',sql,1,true)
    assert.is_nil(sql:find('COUNT(DISTINCT',1,true))
  end)
  it('emits idiomatic DataFrame windows and retains the strict SQL path',function()
    local body='by team; var score; ranks r;'
    local native=compile('ties=dense fraction',body,nil,'idiomatic').sql.python
    assert.matches('F.dense_rank().over(',native,1,true)
    assert.matches('F.max(',native,1,true)
    assert.is_nil(native:find('spark.sql(',1,true))
    local strict=compile('ties=dense fraction',body,nil,'strict').sql.python
    assert.matches('spark.sql(',strict,1,true)
  end)
  it('rejects ambiguous options, bad variable lists and output collisions',function()
    for _,bad in ipairs{'groups=0','groups=-1','groups=1.5','ties=average','ties=low ties=high',
        'groups=3 percent','nplus1 fraction','percent percent','normal=blom'} do
      assert.is_false(compile(bad,'var score;').ok,bad)
    end
    for _,bad in ipairs{'ranks r;', 'by team notsorted;','by unknown;', 'var missingvar;',
        'var team;', 'var score score;', 'by id; var id;', 'var score; ranks other;',
        'var score other; ranks same SAME;', 'var score other; ranks r;', 'var score; var other;'} do
      assert.is_false(compile('',bad).ok,bad)
    end
  end)
end)
