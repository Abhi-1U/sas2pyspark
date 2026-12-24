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

--- Capture bounded query results in driver memory. Never put untrusted
--- text directly into generated SQL, even for a fallback expression.
local python=require('sas2pyspark.transpilers.python')
local M={}

function M.emit(lines,bundle,root,frame,clean)
  local parameters=bundle.macro_parameters
  local symputx=root.target and root.target.properties and root.target.properties.symputx
  local macro=root.macro
  local function add(s) lines[#lines+1]=s end
  local function pending(id,count)
    local keys={}
    for key,field in pairs(parameters.parameters) do
      if field.after_capture and field.after_capture>=id and field.after_capture<id+(count or 1) then
        keys[#keys+1]=key
      end
    end
    table.sort(keys)
    return keys
  end
  local function initialize_text()
    parameters.runtime_text=true
    bundle.macro_helpers.capture_text=[=[def _sas_capture_text(value, character):
    if character:
        return "" if value is None else str(value).strip(" ")
    return "." if value is None else format(float(value), ".15g")


]=]
  end
  local function sql_expr(text,argument)
    if not text then return 'numeric_sql('..argument..')' end
    bundle.macro_helpers.capture_sql=[=[def _sas_capture_sql(value):
    return "CAST(X'" + value.encode("utf-8").hex() + "' AS STRING)"


]=]
    return '_sas_capture_sql('..argument..')'
  end
  local function bind_text(keys)
    for _,key in ipairs(keys) do
      add('sql_parameters['..python.literal(key)..'] = '..parameters.parameters[key].python)
    end
  end
  local function save(m,variable)
    local id=m.id
    local keys=pending(id,m.count)
    local text=m.type.kind=='character'
    local flag=text and 'True' or 'False'
    local capture='macro_'..(m.name or 'symputx')..'_'..id
    if m.separator then
      initialize_text()
      -- The SAS macro value has a finite length. Cap rows too, including
      -- empty strings with an empty separator, and check bytes incrementally.
      bundle.macro_helpers.capture_list=[=[def _sas_capture_list(frame, character, separator):
    values, labels, size = [], [], 0
    for row in frame.limit(65535).toLocalIterator():
        label = _sas_capture_text(row[0], character)
        size += len(label.encode("utf-8")) + (len(separator.encode("utf-8")) if values else 0)
        if size > 65534 or len(values) >= 65534:
            raise ValueError("SELECT INTO list exceeds 65534 bytes or elements")
        values.append(label if character else row[0])
        labels.append(label)
    return values, separator.join(labels)


]=]
      add(capture..', macro_text['..id..'] = '..python.call('_sas_capture_list',{variable,flag,python.literal(m.separator,true)}))
      local typ=text and 'STRING' or 'DOUBLE'
      add('macro_values['..id..'] = "CAST(ARRAY(" + ", ".join('..sql_expr(text,'v')..' for v in '..capture..') + ") AS ARRAY<'..typ..'>)"')
      if bundle.native_columns then add('macro_numbers['..id..'] = '..capture) end
    else
      local index,indent=tostring(id),''
      if m.count then
        add('macro_rows = '..variable..'.take('..m.count..')')
        if m.required then
          add('if len(macro_rows) < '..m.required..':')
          add('    raise ValueError("SELECT INTO range did not assign &'..m.required_name..' (requires '..m.required..' rows)")')
        end
        add('for binding, row in enumerate(macro_rows, start='..id..'):')
        variable,index,indent='row[0]','binding','    '
      end
      if text or parameters.runtime_text or m.count then initialize_text() end
      add(indent..capture..' = '..(text and '_sas_capture_text('..variable..', True)' or variable))
      if bundle.native_columns then add(indent..'macro_numbers['..index..'] = '..capture) end
      add(indent..'macro_values['..index..'] = '..sql_expr(text,capture))
      if parameters.runtime_text then
        add(indent..'macro_text['..index..'] = '..(text and capture or '_sas_capture_text('..capture..', False)'))
      end
    end
    bind_text(keys)
  end
  if symputx then
    add('# CALL SYMPUTX uses the last observation to reach the call.')
    if symputx.ordinal then frame=frame..'.orderBy('..python.literal(symputx.ordinal)..', ascending=False)' end
    add('macro_row = '..frame..'.first()')
    add('if macro_row is None:')
    add('    raise ValueError("No observation reached CALL SYMPUTX")')
    for _,field in ipairs(symputx.fields) do save(field,'macro_row['..python.literal(field.field)..']') end
  elseif macro.singleton and not macro.separator and not macro.count and macro.type.kind=='numeric' and
      not clean and not bundle.native_columns and not parameters.runtime_text then
    add('macro_values['..macro.id..'] = numeric_sql('..frame..'.first()[0])')
  else
    add('# SELECT INTO :'..macro.name)
    if not macro.separator and not macro.count then
      if macro.singleton then frame=frame..'.first()[0]'
      else
        add('macro_row = '..frame..'.first()')
        add('if macro_row is None:')
        add('    raise ValueError("SELECT INTO :'..macro.name..' returned no rows")')
        frame='macro_row[0]'
      end
    end
    save(macro,frame)
  end
end

return M
