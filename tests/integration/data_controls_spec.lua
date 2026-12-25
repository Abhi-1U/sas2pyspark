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

local function compile(body,mode,standalone)
  return compiler.transpile('data result; set src; '..body..' run;',{
    dialect='pyspark',spark_profile='minio-delta',spark_fidelity=mode,
    spark_lazy_work=mode=='idiomatic',spark_native_inputs=mode=='idiomatic',
    spark_loop_strategy='auto',standalone=standalone,missing_policy='collapse',
    schema_provider={src={{name='x',type='numeric'},{name='kind',type='character',length=5}}}
  })
end

local function accepts(body,mode,standalone)
  local result=compile(body,mode,standalone)
  assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
  local job=result.sql.python
  if standalone then
    for _,token in ipairs{'sas_runtime','addPyFile','mpmath','openpyxl'} do
      assert.is_nil(job:find(token,1,true),token)
    end
  end
  return job,result.sql.output_manifest.tables[1].columns
end

describe('SELECT, LEAVE and CALL MISSING',function()
  it('keeps nested actions, comma lists, null actions and the statement after END',function()
    local ast,issues=grammar.parse([[
      data out;
        select (upcase(kind));
          when ('DEP', 'FEE') do;
            select;
              when (x>0) leave;
              otherwise;
            end;
          end;
          when ('NO') ;
          otherwise x=0; y=1;
        end;
        leave=1;
      run;
    ]])
    assert.same({},issues)
    local ok,message=nodes.assert_node_shape(ast)
    assert.is_true(ok,message)
    local entries=ast.units[1].statements
    assert.equals(2,#entries)
    local outer=entries[1]
    assert.equals('SelectGroup',outer.tag)
    assert.equals('FunctionCall',outer.selector.tag)
    assert.equals(2,#outer.clauses)
    assert.equals(2,#outer.clauses[1].conditions)
    local inner=outer.clauses[1].action.statements[1]
    assert.equals('SelectGroup',inner.tag)
    assert.is_nil(inner.selector)
    assert.equals('Leave',inner.clauses[1].action.tag)
    assert.same({},inner.otherwise.statements)
    assert.same({},outer.clauses[2].action.statements)
    assert.equals(2,#outer.otherwise.statements)
    assert.equals('leave',entries[2].target.key)
  end)

  for _,mode in ipairs{'idiomatic','strict'} do
    it('keeps LEAVE local to nested folds and preserves the manifest in standalone '..mode,function()
      local code,cols=accepts([[
        total=0;
        do i=1 to 3;
          if i=1 then continue;
          do while(total<100);
            total=total+1;
            if total>=x then leave;
          end;
          if total>10 then leave;
        end;
      ]],mode,true)
      assert.equals(4,#cols)
      assert.matches('exited',code,1,true)
      if mode=='idiomatic' then assert.matches('can_leave=True',code,1,true) end
    end)
    it('resolves simple and searched SELECT groups in '..mode,function()
      local code,cols=accepts([[
        select (x);
          when (.,0) call missing(kind);
          when (1) do; x=2; if x=2 then leave; kind='bad'; end;
          otherwise;
        end;
        select; when (x>1, missing(x)) score=1; when (x<=1) score=0; end;
      ]],mode,true)
      assert.equals(3,#cols)
      assert.matches('SAS SELECT has no matching WHEN and no OTHERWISE',code,1,true)
    end)
    it('retains the unmatched-row error for empty WHEN actions in a loop in '..mode,function()
      local job=accepts('do i=1 to 2; select(i); when (1) ; end; output; end;',mode,true)
      assert.matches('SAS SELECT has no matching WHEN and no OTHERWISE',job,1,true)
      if mode=='idiomatic' then assert.matches('updated = unmatched_if.otherwise(updated)',job,1,true) end
    end)
    it('uses the declared widths and accepts OF and multidimensional list members in '..mode,function()
      local code,cols=accepts([[
        array m[2,2] v1-v4;
        if x=0 then call missing(x,kind);
        if x=1 then call missing(of m[*]);
        if x=2 then call missing(of v1-v3);
        if x=3 then call missing(m[2,1]);
        if x=4 then call missing(of _character_);
      ]],mode,false)
      assert.equals(6,#cols)
      assert.equals(5,cols[2].sas.length)
      assert.is_nil(code:find('SAS.call_missing',1,true))
    end)
  end

  it('generates standalone Python for long SELECT mappings and comma lists',function()
    local branches,values={},{}
    for i=1,220 do
      branches[i]=('when (%d) rank=%d;'):format(i,i)
      values[i]=tostring(-i)
    end
    local job=accepts('select (x); '..table.concat(branches,' ')..
      ' when ('..table.concat(values,',')..') rank=-1; otherwise rank=0; end;','idiomatic',true)
    assert.matches('.otherwise(0.0)',job,1,true)
  end)

  it('retains a diagnostic for malformed or invalid control flow',function()
    for _,case in ipairs{
      {'leave;','SEM-LEAVE'},
      {'if x then do; leave; end;','SEM-LEAVE'},
      {'select; when(1) continue; end;','SEM-CONTINUE'},
      {'select; otherwise; end;','PAR-301'},
      {'select; when() x=1; end;','PAR-103'},
      {'select; when(x) x=1; otherwise;','PAR-101'},
      {'call missing();','FUNC-ARITY'},
      {'call missing(3);','FUNC-MISSING'},
      {'call missing(x,);','PAR-301'},
      {'do i=1 to 3; call missing(i); end;','SEM-DO-INDEX'},
    } do
      local r=compile(case[1],'idiomatic',false)
      assert.is_false(r.ok,case[1])
      assert.equals(case[2],r.diagnostics[1].code,case[1])
    end
  end)
end)
