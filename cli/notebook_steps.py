# MIT License
#
# Copyright (c) 2026 Abhishek Ulayil
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

"""Render only facts from the compiler. Do not infer business rules from names."""
from notebook_header import _code, _text


def _names(values, limit=8):
    names = [_code(item) for item in values[:limit]]
    if len(values) > limit:
        names.append(f"and {len(values) - limit} more")
    return ", ".join(names)


def flow(labels, depth, steps, start, stop):
    """List the steps present in the executable body, in emitted order."""
    rows = []
    for line, (indent, number, title, key) in labels.items():
        if not start < line < stop or indent != depth or key not in steps:
            continue
        step = steps[key]
        inputs = _names(step["inputs"]) or ("Inline rows" if "inline_rows" in step else "—")
        outputs = _names(step["outputs"]) or "—"
        operation = _text(title.partition(" -> ")[0])
        rows.append(f"| [{number}](#sas-step-{key}) | {operation} | {inputs} | {outputs} |")
    if len(rows) < 2:
        return ""
    return ("## Data flow\n\n"
            "Follow the SAS line links to the transformation cells. Logical sort notes appear in place.\n\n"
            "| SAS line | Operation | Input datasets | Output datasets |\n"
            "| ---: | --- | --- | --- |\n" + "\n".join(rows))


def step_heading(number, operation, datasets, step):
    title = f"### {_text(operation)} · SAS line {number}"
    if not step:
        return title + ("\n\n" + _names(datasets.split(", ")) if datasets else "")
    heading = [f'<a id="sas-step-{step["id"]}"></a>\n\n{title}']
    fields = []
    if "inline_rows" in step:
        fields.append(f'**Input**  {step["inline_rows"]} inline observations')
    elif step["inputs"]:
        fields.append("**Read**  " + _names(step["inputs"]))
    if step["outputs"]:
        fields.append("**Produce**  " + _names(step["outputs"]))
    elif datasets:
        fields.append("**Produce**  " + _names(datasets.split(", ")))
    if step["frames"]:
        label = "DataFrame" if len(step["frames"]) == 1 else "DataFrames"
        fields.append(f"**{label}**  " + _names(step["frames"]))
    if fields:
        heading.append("  \n".join(fields))

    notes = []
    if step.get("deduplicate"):
        notes.append("Use the BY values as the duplicate key. "
                     + ("Keep the first observation in input order for each key."
                        if step.get("first_in_order") else "Keep one observation per key."))
        if step.get("duplicates"):
            notes.append(f'Send the other observations to {_code(step["duplicates"])}.')
    if step.get("sort"):
        notes.append("The SAS sort keys are " + _names(step["sort"]) + ".")
    if step.get("merge"):
        keys = _names(step.get("merge_keys", []))
        mode = "sequential match" if step["merge"] == "sequential" else "lookup"
        notes.append(f"Use a {mode} merge" + (f" by {keys}" if keys else "") + ".")
        if step["merge"] == "sequential":
            notes.append("A value read from a later input can overwrite an earlier value, even when missing.")
        if step.get("unique_checks"):
            notes.append("Check for duplicate BY keys in " + _names(step["unique_checks"]) + ".")
    if step.get("by"):
        group = "consecutive groups" if step.get("consecutive") else "groups"
        notes.append(f'Process {group} by {_names(step["by"])}.')
    if step.get("order"):
        notes.append("Use observation order " + _names(step["order"]) + ".")
    if step.get("rank_columns"):
        rank = step["rank"]
        order = "descending" if rank.get("descending") else "ascending"
        notes.append(f'Rank {_names(step["rank_columns"])} in {order} order'
                     + (f' with {_code("TIES=" + rank["ties"])}' if rank.get("ties") else "")
                     + (f' and {_code("GROUPS=" + str(rank["groups"]))}' if rank.get("groups") else "") + ".")
    if step.get("loops"):
        notes.append("Iterate over " + _names(step["loops"]) + ".")
        if step.get("loop_output"):
            notes.append("The loop contains an explicit OUTPUT statement.")
        if step.get("early_exit"):
            notes.append("The loop can end early.")
    for key, message in (
        ("joins", "SQL join types include "),
        ("groups", "SQL grouping uses "),
        ("state", "Carry values across observations for "),
        ("counters", "Increment by one for "),
        ("accumulators", "Accumulate "),
    ):
        if step.get(key):
            notes.append(message + _names(step[key]) + ".")
    state = set(step.get("state", []) + step.get("accumulators", []) + step.get("counters", []))
    assigned = [name for name in step.get("assigned", []) if name not in state]
    if assigned:
        notes.append("Calculate or update " + _names(assigned) + ".")
    for item in step.get("conditional_outputs", []):
        notes.append(f'Output to {_code(item["output"])} when {_code(item["flag"])} is true.')
    if step.get("filter_fields"):
        notes.append("The row filter references " + _names(step["filter_fields"]) + ".")
    elif step.get("filtered"):
        notes.append("This step includes a row filter.")
    if step.get("distinct"):
        notes.append("The query includes DISTINCT.")
    if step.get("deferred"):
        notes.append("Keep this version as a DataFrame. A later step replaces the same dataset before publication.")
    if notes:
        heading.append("\n".join("- " + note for note in notes))
    return "\n\n".join(heading)
