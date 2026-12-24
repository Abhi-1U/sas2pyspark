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

--- Signatures for functions evaluated by sas_runtime in generated Python jobs.
local M={native=require('sas2pyspark.dialects.spark_native'),specs={},cat={CAT=true,CATS=true,CATT=true,CATX=true,CATQ=true}}

-- n = numeric, c = character, a = either. A final * repeats the last type.
local function add(names, min, shape, result, kernel, metadata)
  for name in names:gmatch('%S+') do
    M.specs[name]={min=min,shape=shape,result=result,kernel=kernel or name:lower(),metadata=metadata}
  end
end

local volatile={UUIDGEN=true}
for name in ('RAND NORMAL RANUNI UNIFORM RANBIN RANEXP RANNOR RANPOI'):gmatch('%S+') do
  volatile[name]=true
end
add('RAND',1,'cn*')
add('NORMAL RANUNI UNIFORM RANEXP RANNOR',1,'n')
add('RANBIN',3,'nnn')
add('RANPOI',2,'nn')
add('SCANQ',2,'cncc',200)
add('NLITERAL',1,'c',200)
add('VVALUE',1,'a',200)
add('INPUTC PUTC',2,'ccn',200)
add('INPUTN',2,'ccnn')
add('PUTN',2,'ncnn',200)
add('UUIDGEN',0,'nn',36)
add('ARCOS ARSIN ATAN COS COSH SIN SINH TAN TANH',1,'n')
add('ATAN2',2,'nn')
add('COMPOUND MORT SAVING',4,'nnnn')
add('NPV',4,'nnn*')
add('IRR',3,'nn*')

add('MOD MODZ DIVIDE TRUNC BETA LBETA',2,'nn')
add('FUZZ FACT GAMMA LGAMMA DIGAMMA TRIGAMMA ERF ERFC AIRY DAIRY INTZ CEIL CEILZ FLOOR FLOORZ',1,'n')
add('COMPFUZZ',2,'nnnn')
add('CONSTANT',1,'cn')
add('ROUNDE ROUNDZ',1,'nn')
add('YYQ',2,'nn','date')
add('DATEJUL',1,'n','date')
add('NWKDOM',4,'nnnn','date')
add('HOLIDAY',2,'cn','date')
add('QTR JULDATE JULDATE7',1,'n')
add('WEEK',1,'nc')
add('DATDIF',3,'nnc')
add('YRDIF',2,'nnc')
add('SAS_INTNX_DYNAMIC',3,'cnnc','numeric','intnx_dynamic')
add('SAS_INTCK_DYNAMIC',3,'cnnc','numeric','intck_dynamic')
add('INTTEST',1,'c')
add('INTCYCLE INTSHIFT',1,'c',32)
add('INTCINDEX',2,'cn')
add('INTFMT',1,'cc',32)
add('INTFIT',3,'nnc',32)
add('INTGET',3,'nnn',32)
add('INTSEAS',1,'ca')
add('INTINDEX',2,'cna')
add('TZONEID TZONENAME',0,'',64)
add('TZONEOFF',0,'aa')
add('TZONOFF',0,'aa','numeric','tzoneoff')
add('TZONES2U TZONEU2S',0,'aa','datetime')
add('TZONUE2S',0,'aa','datetime','tzoneu2s')

add('UPCASE LOWCASE TRIM TRIMN STRIP COMPBL KUPCASE KLOWCASE KTRIM KTRIMN KSTRIP',1,'c','source')
add('LEFT RIGHT REVERSE KLEFT KRIGHT',1,'c','source',nil,'length')
add('PROPCASE KPROPCASE',1,'cc','source')
add('CAT CATS CATT',1,'a*',200)
add('CATX',2,'ca*',200)
add('IFN',3,'nnnn')
add('IFC',3,'nccc',200)
add('CHOOSEC',2,'nc*',200)
add('SCAN',2,'cncc',200)
add('COMPRESS',1,'ccc','source')
add('SUBSTR',2,'cnn','source')
add('SAS_SUBSTR_ASSIGN',4,'cncn','source','substr_assign','length')
add('SAS_CHAR_FIT',2,'cn','source','char_fit')
add('SAS_CHAR_PAD',2,'cn','source','char_pad')
add('CATQ',2,'ca*',200)
add('KLENGTH KLENGTHB',1,'c')
add('LENGTH LENGTHN',1,'a')
add('LENGTHC LENGTHM',1,'a',nil,nil,'length')
add('SUBSTRN',2,'ann','source')
add('SUBPAD',2,'cnn',200)
add('KSUBSTR KSUBSTRB',2,'cnn','source')
add('CHAR',2,'cn',1)
add('FIRST',1,'c',1)
add('BYTE',1,'n',2)
add('KBYTE',1,'n',4)
add('RANK KRANK',1,'c')
add('COLLATE',0,'nnn',200)
add('REPEAT',2,'cn',200)
add('TRANWRD TRANSTRN KTRANWRD',3,'ccc',200)
add('TRANSLATE KTRANSLATE',3,'cc*','source')
add('QUOTE',1,'cc',200)
add('DEQUOTE',1,'c','source')
add('URLENCODE URLDECODE HTMLENCODE HTMLDECODE',1,'c',32767)
add('INDEXC KINDEXC',2,'cc*')
add('INDEXW COUNT COUNTC',2,'ccc')
add('KINDEX',2,'cc')
add('KVERIFY VERIFY',2,'cc*')
add('COUNTW KCOUNTW',1,'ccc')
add('FIND',2,'ccaa')
add('FINDC',1,'ccaa')
add('FINDW',2,'ccaaa')
add('COMPARE',2,'ccc')
add('COMPLEV COMPGED',2,'ccaa')
add('SPEDIS',2,'cc')
add('SOUNDEX',1,'c',200)
add('KSCAN',2,'cncc',200)
add('KCOMPRESS',1,'ccc','source')
add('KCVT',3,'ccc','source')
add('PRXPARSE',1,'c','numeric','prxparse_compiled')
add('PRXCHANGE',3,'anc',200)
add('PRXMATCH',2,'ac')
add('SAS_PRXPOSN',3,'nnc',200,'prxposn_handle')
add('SAS_PRXPAREN',2,'nc','numeric','prxparen_handle')
add('SAS_PRXPOSN_NEXT',5,'nncnn',200,'prxposn_next')
add('SAS_PRXPAREN_NEXT',4,'ncnn','numeric','prxparen_next')
add('SAS_PRXPOSN_POSITION',3,'nnc','numeric','prxposn_position')
add('SAS_PRXPOSN_LENGTH',3,'nnc','numeric','prxposn_length')
add('SAS_PRXPOSN_NEXT_POSITION',5,'nncnn','numeric','prxposn_next_position')
add('SAS_PRXPOSN_NEXT_LENGTH',5,'nncnn','numeric','prxposn_next_length')
add('SAS_PRXNEXT_POSITION',4,'nnnc','numeric','prxnext_position')
add('SAS_PRXNEXT_LENGTH',4,'nnnc','numeric','prxnext_length')
add('SAS_PRXNEXT_START',4,'nnnc','numeric','prxnext_start')
add('SAS_PRXSUBSTR_POSITION',2,'nc','numeric','prxsubstr_position')
add('SAS_PRXSUBSTR_LENGTH',2,'nc','numeric','prxsubstr_length')
for kind in ('ALNUM ALPHA DIGIT LOWER UPPER SPACE PUNCT CNTRL GRAPH PRINT XDIGIT FIRST NAME'):gmatch('%S+') do
  add('ANY'..kind..' NOT'..kind,1,'cn')
end

local function expected(spec, i)
  local len=#spec.shape
  if spec.shape:sub(-1)=='*' then i=math.min(i,len-1) end
  return spec.shape:sub(i,i)
end

function M.resolve(node,name,arguments,resolve,reject)
  local spec=M.specs[name]
  local max=spec.shape:sub(-1)=='*' and 32767 or #spec.shape
  if #arguments<spec.min or #arguments>max or
      ((name=='TRANSLATE' or name=='KTRANSLATE') and #arguments%2==0) then
    reject(node,'FUNC-ARITY','Invalid '..name..' argument count')
  end
  local args={}
  for i,argument in ipairs(arguments) do
    local val=resolve(argument)
    local kind=expected(spec,i)
    local predicate=i==1 and (name=='IFN' or name=='IFC') and val.type.kind=='boolean'
    if kind=='n' and val.type.kind~='numeric' and not predicate or kind=='c' and val.type.kind~='character' or
        kind=='a' and val.type.kind~='numeric' and val.type.kind~='character' then
      reject(argument,'FUNC-TYPE',name..' argument '..i..' has incompatible SAS type')
    end
    args[i]=val
  end
  if name=='PRXPARSE' and (args[1].kind~='literal' or args[1].macro_parts) then
    reject(node,'FUNC-PRX-HANDLE','PRXPARSE requires a constant pattern for a job-scoped handle')
  end
  local result=spec.result
  local typ={kind='numeric'}
  if type(result)=='number' or result=='source' then
    typ={kind='character',length=result=='source' and (args[1].type.length or 32) or result}
  elseif result=='date' or result=='datetime' then
    typ.semantic_kind,typ.representation=result,'sas'
  end
  return {kind='call',function_id=name,args=args,type=typ,span=node.span,
    resolved_signature=spec.metadata and {length=args[1].type.length} or nil,
    semantics=volatile[name] and {volatile=true} or not name:match('^TZON') and {replay_safe=true} or nil}
end

-- These signatures are rendered as SQL expressions by bind below and can
-- safely reference Spark higher-order lambda variables.
function M.inline_call(expr)
  local id=expr.function_id
  return M.native[id] or M.cat[id] and id~='CATQ' or id=='FIND' and #expr.args==2 or
    expr.resolved_signature and expr.resolved_signature.character_native
end

function M.bind(functions,used,patterns)
  local native={}
  for _,name in ipairs({'PRXMATCH','SCAN','COMPRESS','COUNTW'}) do native[name]=functions[name] end
  for name,spec in pairs(M.specs) do
    functions[name]=function(args,node,ctx)
      local signature=node.resolved_signature
      if native[name] and signature and
          (signature.character_native or name=='PRXMATCH' and signature.pattern) then
        return native[name](args,node,ctx)
      end
      if name=='PRXCHANGE' then
        local pattern,times=node.args[1],node.args[2]
        if pattern.kind=='literal' and type(pattern.value)=='string' and not pattern.macro_parts and
            require('sas2pyspark.functions.numeric').constant_numeric(times)==-1 and not times.macro_parts and
            not (times.operand and times.operand.macro_parts) then
          local target,replacement=pattern.value:match('^s/([%w_ ]+)/([%w_ ]*)/$')
          if target then
            return "REPLACE(COALESCE("..args[3]..", ''), '"..target.."', '"..replacement.."')"
          end
        end
      end
      if name=='FIND' and #args==2 then
        return "CASE WHEN COALESCE("..args[2]..", '') = '' THEN 0 ELSE "..functions.INDEX(args)..' END'
      end
      local kernel=spec.kernel
      if name=='PRXPARSE' then
        local pattern=node.args[1].value
        local id=patterns.index[pattern]
        if not id then
          id=#patterns+1
          patterns[id],patterns.index[pattern]=pattern,id
        end
        table.insert(args,1,tostring(id))
      elseif (name=='PRXMATCH' or name=='PRXCHANGE') and
          (node.args[1].type or node.args[1].value_type).kind=='numeric' then
        kernel=kernel..'_handle'
      end
      if M.cat[name] then
        for i,arg in ipairs(node.args) do
          if (arg.type or arg.value_type).kind=='numeric' then
            args[i]=M.native.SAS_CAT_NUMBER({args[i]},arg)
          end
        end
        if name~='CATQ' then
          local fields={}
          for i=1,#args do
            local v="COALESCE("..args[i]..", '')"
            local arg=node.args[i]
            if (arg.type or arg.value_type).kind=='numeric' then v=args[i]
            elseif name=='CATS' then v='TRIM('..v..')'
            elseif name=='CATT' then v='RTRIM('..v..')'
            elseif name=='CATX' and i>1 then v="NULLIF(TRIM("..v.."), '')" end
            fields[i]=v
          end
          return (name=='CATX' and 'CONCAT_WS(' or 'CONCAT(')..table.concat(fields,', ')..')'
        end
      end
      if ctx.options.yearcutoff and (name=='YYQ' or name=='DATEJUL' or name=='JULDATE') then
        args[#args+1]=tostring(ctx.options.yearcutoff)
      elseif name=='PUTN' and ctx.options.locale then
        while #args<4 do args[#args+1]='NULL' end
        args[5]="'"..ctx.options.locale.."'"
      elseif name=='INPUTN' then
        while #args<4 do args[#args+1]='NULL' end
        args[5]="'"..(ctx.options.datestyle or 'MDY').."'"
        args[6]=tostring(ctx.options.yearcutoff or 1926)
      end
      used[kernel]=true
      if spec.metadata and node.resolved_signature and node.resolved_signature.length then
        args[#args+1]=tostring(node.resolved_signature.length)
      end
      -- The existing SQL path and the DataFrame path resolve the same Spark UDF.
      return 'sasrt_'..kernel..'('..table.concat(args,', ')..')'
    end
  end
end

return M
