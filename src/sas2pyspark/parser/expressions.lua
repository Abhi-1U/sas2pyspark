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

--- DATA-step scalar expressions. Use the literal lexer on the original source
--- so a token in a nested statement keeps its original byte span.
local lpeg = require('lpeg')
local tokens = require('sas2pyspark.lexer.tokens')
local literals = require('sas2pyspark.lexer.literals')
local nodes = require('sas2pyspark.ast.nodes')
local comments = require('sas2pyspark.lexer.comments')
local M = {}

local skip = comments.skip * lpeg.Cp()
local operator = tokens.op * lpeg.Cp()
local identifier = tokens.ident * lpeg.Cp()
local format_spec = tokens.format_spec * lpeg.Cp()
local precedence = {
  ['or']=1, ['and']=2, ['=']=3, eq=3, ne=3, ['^=']=3, ['~=']=3,
  ['in']=3,
  ['>']=3, ['<']=3, ['>=']=3, ['<=']=3, gt=3, lt=3, ge=3, le=3,
  ['||']=4, ['+']=5, ['-']=5, ['*']=6, ['/']=6, ['**']=7,
}
local aliases = {['&']='and', ['|']='or', ['!']='or', ['!!']='||', ['^']='not', ['~']='not'}
local where_ops = {like='LikeExpression',contains='ContainsExpression',between='BetweenExpression',is='IsNullExpression'}

-- Expand explicit OF variable lists and numbered ranges before resolving
-- function arity. Leave a variable named "of" alone when used by itself.
function M.of_list(source,start,limit,span)
  local keyword,pos=lpeg.match(identifier,source,start)
  if not keyword or keyword.key~='of' or pos>=limit then return end
  pos=lpeg.match(skip,source,pos)
  local refs={}
  while pos<limit do
    local first=pos
    local id,after=lpeg.match(identifier,source,pos)
    if not id or after>limit then break end
    pos=lpeg.match(skip,source,after)
    local open=source:sub(pos,pos)
    local close=({['[']=']',['{']='}', ['(']=')'})[open]
    local selector=not id.quoted and ({_numeric_='numeric',_character_='character',_all_='all'})[id.key]
    if close or selector or open==':' then
      if close then
        pos=lpeg.match(skip,source,pos+1)
        if source:sub(pos,pos)~='*' then return end
        pos=lpeg.match(skip,source,pos+1)
        if pos>=limit or source:sub(pos,pos)~=close then return end
        pos,selector=pos+1,'array'
      elseif open==':' then
        pos,selector=pos+1,'prefix'
      end
      refs[#refs+1]=nodes.new('OfList',{name=nodes.identifier(id.raw),selector=selector,span=span(first,pos)})
      pos=lpeg.match(skip,source,pos)
    elseif open=='-' then
      local last,finish=lpeg.match(identifier,source,lpeg.match(skip,source,pos+1))
      if not last or finish>limit then return end
      local prefix,lo=id.raw:match('^(.-)(%d+)$')
      local suffix,hi=last.raw:match('^(.-)(%d+)$')
      if not lo or not hi or prefix:lower()~=suffix:lower() or #lo>9 or #hi>9 then return end
      local width=lo:sub(1,1)=='0' and #lo or 1
      lo,hi=tonumber(lo),tonumber(hi)
      if hi<lo or hi-lo+#refs>=32767 then return end
      for i=lo,hi do
        local raw=prefix..string.format('%0'..width..'d',i)
        refs[#refs+1]=nodes.variable_ref{name=nodes.identifier(raw),span=span(first,finish)}
      end
      pos=lpeg.match(skip,source,finish)
    else
      refs[#refs+1]=nodes.variable_ref{name=nodes.identifier(id.raw),span=span(first,after)}
    end
  end
  if #refs>0 and source:sub(pos,pos):match('[,)]') then return refs,pos end
end

local list_functions={sum=true,mean=true,min=true,max=true,median=true,n=true,nmiss=true,cmiss=true,
  std=true,var=true,range=true,smallest=true,largest=true,coalesce=true,coalescec=true,
  cat=true,catx=true,cats=true,catt=true,css=true,cv=true,uss=true,pctl=true,iqr=true,geomean=true,harmean=true,
  choosen=true,ordinal=true,whichc=true,whichn=true,irr=true,npv=true}

function M.parse(source, start, opts)
  local limit = opts and opts.stop_pos or #source + 1
  local pos = start or 1
  local span = tokens.span_index(source)
  local diagnostics = {}
  local function advance()
    pos = math.min(limit, lpeg.match(skip, source, pos))
  end
  local function fail(message)
    diagnostics[#diagnostics+1] = {code='PAR-EXPR', severity='error',
      message=message, span=span(pos, math.min(pos+1, limit))}
  end
  local expression
  local function primary()
    advance()
    local first, ch = pos, source:sub(pos,pos)
    if pos >= limit then return fail('Expected operand') end
    local prefix, after_prefix
    if ch=='^' or ch=='~' then
      prefix,after_prefix='not',pos+1
    elseif ch=='n' or ch=='N' then
      local op,after=lpeg.match(operator,source,pos)
      if op=='not' then
        local next_operand=lpeg.match(skip,source,after)
        if next_operand<limit and source:sub(next_operand,next_operand):match("[%w_('\".+~^%-]") then
          prefix,after_prefix=op,after
        end
      end
    end
    if ch == '+' or ch == '-' or prefix then
      local op = prefix or ch
      pos = after_prefix or pos + 1
      -- Unary signs, NOT and exponentiation share the right-associative
      -- group. For example -2**2 means -(2**2), while 2**-2 means 2**(-2).
      local operand = expression(precedence['**'])
      if operand then return nodes.unary_expr{operator=op, operand=operand,
        span=span(first,operand.span.end_offset)} end
      return
    end
    if ch == '(' then
      pos = pos + 1
      local inner = expression(1)
      if not inner then return end
      advance()
      if pos >= limit or source:sub(pos,pos) ~= ')' then return fail('Expected )') end
      pos = pos + 1
      return nodes.new('ParenthesizedExpr',{expression=inner,span=span(first,pos)})
    end
    local id, after = lpeg.match(identifier, source, pos)
    if id and after <= limit then
      pos = after
      if id.key=='' then return fail('Empty name literal') end
      local name=nodes.identifier(id.raw)
      local reference=nodes.variable_ref{name=name,span=span(first,pos)}
      advance()
      if not name.quoted and (name.key=='first' or name.key=='last') and
          pos<limit and source:sub(pos,pos)=='.' then
        pos=pos+1
        advance()
        local field, finish=lpeg.match(identifier,source,pos)
        if not field or finish>limit or field.key=='' then return fail('Expected BY variable after '..name.key) end
        pos=finish
        return nodes.new('FirstLastRef',{which=name.key:upper(),name=nodes.identifier(field.raw),
          span=span(first,pos)})
      end
      local open=source:sub(pos,pos)
      if pos<limit and open=='.' then
        local method,finish=lpeg.match(identifier,source,lpeg.match(skip,source,pos+1))
        if not method or (method.key~='find' and method.key~='check') then
          return fail('Expected a FIND or CHECK lookup')
        end
        pos=finish
        advance()
        if source:sub(pos,pos)~='(' then return fail('Expected ( after hash method') end
        pos=pos+1
        advance()
        local keys={}
        while pos<limit and source:sub(pos,pos)~=')' do
          local tag,after_tag=lpeg.match(identifier,source,pos)
          if not tag or tag.key~='key' then return fail('Expected KEY: variable') end
          pos=lpeg.match(skip,source,after_tag)
          if source:sub(pos,pos)~=':' then return fail('Expected : after KEY') end
          local field,after_field=lpeg.match(identifier,source,lpeg.match(skip,source,pos+1))
          if not field or after_field>limit then return fail('Expected a hash key variable') end
          keys[#keys+1]=nodes.identifier(field.raw)
          pos=after_field
          advance()
          if source:sub(pos,pos)~=',' then break end
          pos=pos+1
          advance()
          if source:sub(pos,pos)==')' then return fail('Expected another KEY: variable') end
        end
        if pos>=limit or source:sub(pos,pos)~=')' then return fail('Expected ) after hash keys') end
        pos=pos+1
        return nodes.new('HashCall',{object=name,method=method.key,keys=keys,span=span(first,pos)})
      end
      if pos<limit and (open=='[' or open=='{') then
        local close=open=='[' and ']' or '}'
        pos=pos+1
        local indices={}
        repeat
          if #indices>0 then pos=pos+1 end
          local subscript=expression(1)
          if not subscript then return end
          indices[#indices+1]=subscript
          advance()
        until pos>=limit or source:sub(pos,pos)~=','
        if pos>=limit or source:sub(pos,pos)~=close then return fail('Expected '..close..' after array subscript') end
        pos=pos+1
        return nodes.new('ArrayRef',{array=reference,indices=indices,span=span(first,pos)})
      end
      if open~='(' or pos>=limit then return reference end
      pos=pos+1
      advance()
      local args={}
      if source:sub(pos,pos)~=')' then
        while true do
          advance()
          local arg
          if #args==1 and (name.key=='put' or name.key=='input') then
            -- INPUT already returns missing for bad data. Spark has no SAS
            -- invalid-data log or _ERROR_ flag to suppress with ? or ??.
            local quiet=name.key=='input' and source:sub(pos,pos)=='?'
            if quiet then
              pos=pos+(source:sub(pos,pos+1)=='??' and 2 or 1)
              advance()
            end
            local format,after=lpeg.match(format_spec,source,pos)
            if quiet and (not format or after>limit) then return fail('Expected an informat after INPUT modifier') end
            if format and after<=limit then
              arg=nodes.literal{kind='string',value=format,span=span(pos,after)}
              pos=after
            end
          end
          local omitted_lists={compress=1,scan=2,scanq=2,countw=1,findc=1,findw=2}
          if omitted_lists[name.key]==#args and source:sub(pos,pos)==',' then
            arg=nodes.literal{kind='string',value='',span=span(pos,pos+1)}
          elseif name.key=='collate' and #args==1 and source:sub(pos,pos)==',' then
            arg=nodes.literal{kind='missing',value='.',code='.',span=span(pos,pos+1)}
          end
          local refs,finish
          if list_functions[name.key] then refs,finish=M.of_list(source,pos,limit,span) end
          if refs then
            for _,ref in ipairs(refs) do args[#args+1]=ref end
            pos=finish
          else
            arg=arg or expression(1)
            if not arg then return end
            args[#args+1]=arg
          end
          advance()
          if source:sub(pos,pos)~=',' or pos>=limit then break end
          pos=pos+1
        end
      end
      if pos>=limit or source:sub(pos,pos)~=')' then return fail('Expected ) after function arguments') end
      pos=pos+1
      return nodes.function_call{name=name,arguments=args,span=span(first,pos)}
    end
    local literal, issues = literals.scan(source,pos,opts and opts.yearcutoff)
    if not literal or literal.span.end_offset > limit then return fail('Expected DATA-step operand') end
    pos = literal.span.end_offset
    for _,issue in ipairs(issues) do diagnostics[#diagnostics+1] = issue end
    return nodes.literal(literal)
  end
  local function list_item()
    local first,sign=pos,source:sub(pos,pos)
    if sign=='+' or sign=='-' then pos=pos+1; advance() else sign=nil end
    if not sign and source:match('^__sas_runtime_macro_%d+%f[^%w_]',pos) then
      return primary()
    end
    local literal,issues=literals.scan(source,pos,opts and opts.yearcutoff)
    if not literal or literal.span.end_offset>limit or sign and literal.kind~='number' then
      return fail('Expected a literal value in IN list')
    end
    pos=literal.span.end_offset
    for _,issue in ipairs(issues) do diagnostics[#diagnostics+1]=issue end
    local item=nodes.literal(literal)
    if sign then return nodes.unary_expr{operator=sign,operand=item,span=span(first,pos)} end
    return item
  end
  local function in_list(left,negated,prefix)
    advance()
    if source:sub(pos,pos)~='(' or pos>=limit then return fail('Expected ( after IN') end
    pos=pos+1
    local values={}
    while true do
      advance()
      local item=list_item()
      if not item then return end
      local previous=pos
      advance()
      if pos<limit and source:sub(pos,pos)==':' then
        pos=pos+1
        advance()
        local high=list_item()
        if not high then return end
        item=nodes.new('InRange',{low=item,high=high,span=span(item.span.start_offset,pos)})
        previous=pos
        advance()
      end
      values[#values+1]=item
      local delimiter=source:sub(pos,pos)
      if pos<limit and delimiter==')' then
        pos=pos+1
        return nodes.new('InExpression',{value=left,values=values,negated=negated,prefix=prefix,
          span=span(left.span.start_offset,pos)})
      end
      if pos>=limit or delimiter~=',' and (pos==previous or delimiter==':') then
        return fail('Expected a separator or ) in IN list')
      end
      if delimiter==',' then pos=pos+1 end
    end
  end
  local function where_predicate(left,op,negated)
    local args={value=left,negated=negated}
    local function word(key)
      advance()
      local id,after=lpeg.match(identifier,source,pos)
      if id and after<=limit and not id.quoted and id.key==key then pos=after;return true end
    end
    if op=='is' then
      args.negated=word('not')
      if not (word('missing') or word('null')) then return fail('Expected MISSING or NULL after IS') end
    elseif op=='between' then
      args.low=expression(4)
      if not args.low then return end
      if not word('and') then return fail('Expected AND between the two bounds') end
      args.high=expression(4)
      if not args.high then return end
    else
      args.pattern=expression(4)
      if not args.pattern then return end
      if op=='like' and word('escape') then
        args.escape=expression(4)
        if not args.escape then return end
      end
    end
    args.span=span(left.span.start_offset,pos)
    return nodes.new(where_ops[op],args)
  end
  expression = function(minimum)
    local left = primary()
    while left do
      advance()
      if pos >= limit then break end
      local op, after = lpeg.match(operator,source,pos)
      op=aliases[op] or op
      local negated
      if op=='not' then
        local next_op,finish=lpeg.match(operator,source,lpeg.match(skip,source,after))
        if next_op=='in' or opts and opts.where and where_ops[next_op] and next_op~='is' then
          op,after,negated=next_op,finish,true
        end
      end
      local is_where=opts and opts.where and where_ops[op]
      local rank = is_where and 3 or precedence[op]
      if not rank or rank < minimum then break end
      pos = after
      local prefix=not is_where and rank==3 and pos<limit and source:sub(pos,pos)==':' or nil
      if prefix then pos=pos+1 end
      if is_where then left=where_predicate(left,op,negated)
      elseif op=='in' then left=in_list(left,negated,prefix)
      else
        local right = expression(op=='**' and rank or rank+1)
        if not right then return end
        left = nodes.binary_expr{operator=prefix and op..':' or op,left=left,right=right,
          span=span(left.span.start_offset,right.span.end_offset)}
      end
    end
    return left
  end
  local result = expression(1)
  advance()
  if result and pos ~= limit then fail('Unsupported operator or trailing DATA-step expression'); result=nil end
  return result, pos, diagnostics
end

return M
