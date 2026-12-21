from io import StringIO
import math
import re
import shlex
from typing import Any

import pandas as pd
from pandas.api.extensions import ExtensionDtype
import polars as pl

from .star_common import CIF

#####################::: P A R S E R :::#####################

#
# Slow Parser mmcif and STAR files
#
def parseComment(tok, obj):
    ## Reset if CIF.TABLE
    if obj["_admin_state"] == CIF.TABLE:
        obj["_admin_next"] = [CIF.TOKEN, CIF.TABLE]
        obj["_admin_state"] = CIF.NONE
        obj["_admin_current"] = None


def parseEOL(tok, obj):
    obj_block = obj["_admin_datablock"]
    ## Convert to dataframe if CIF.TABLE
    # if obj['_admin_state'] == CIF.TABLE:
    #     tablename = obj['_admin_current']
    #     obj_block[tablename] = pd.DataFrame(obj_block[tablename]['rows'],
    #                                         columns=obj_block[tablename]['columns'])
    # Reset
    obj["_admin_next"] = [CIF.DATABLOCK, CIF.TOKEN, CIF.TABLE]
    obj["_admin_state"] = CIF.NONE
    obj["_admin_current"] = None
    return obj


def parseSeparator(tok, obj):
    # Reset
    obj["_admin_next"] = [CIF.STRING, CIF.NUMBER, CIF.TOKEN, CIF.WORD, CIF.EOF, CIF.EOL]
    return obj


def setHeader(cat, attr, obj):
    # print('HEADER',cat)
    obj_block = obj["_admin_datablock"]
    if cat not in obj_block:
        # Create Table
        obj_block[cat] = {"columns": [], "rows": [[]]}

    obj_block[cat]["columns"].append(attr)
    obj["_admin_current"] = cat  # Current Category to fill in
    obj["_admin_next"] = [CIF.TOKEN, CIF.NUMBER, CIF.STRING, CIF.WORD]
    return obj


def parseNothing(tok, obj):
    """
    * Parse nothing - Use for skipping token(s)
    *
    * @param {Token} - `tok` a token composed of
    * @param {Object} - `obj` the Data Structure
    * @returns {object} - The UNmodified Data Structure
    *
    * @author Jean-Christophe Taveau
    """
    #
    # do nothing
    # print('Nothing')
    pass


def setCategory(cat, attr, obj):
    """
    * Set mmCIF Category
    *
    * @param {Token} - `tok` a token composed of
    * @param {Object} - `obj` the Data Structure
    * @returns {object} - The modified Data Structure
    *
    * @author Jean-Christophe Taveau
    """

    obj_block = obj["_admin_datablock"]
    ## Create object if needed
    if cat not in list(obj_block.keys()):
        obj_block[cat] = {}

    if attr == None:
        obj_block[cat] = 0
    else:
        obj_block[cat][attr] = 0

    obj["_admin_next"] = [CIF.NUMBER, CIF.STRING, CIF.WORD]
    obj["_admin_current"] = cat
    obj["_admin_token"] = attr
    return obj


def parseToken(tok, obj):
    """
    * Parse mmCIF Token: parseHead or parseCat depending of context (CIF.TABLE or CIF.TOKEN)
    *
    * @param {Object} - `tok` a token composed of a type `type` and a value `v`.
    * @param {Object} - `obj` the Data Structure.
    * @returns {object} - The modified Data Structure.
    *
    * @author Jean-Christophe Taveau
    """

    ## Remove the leading underscore `_` and Split `category` and `attribute`
    array = tok["v"][1:].split(".")
    cat = ""
    attr = ""
    if len(array) == 1 and obj["_admin_state"] == CIF.TABLE:
        cat = "table"
        attr = array[0]
    elif len(array) == 1 and obj["_admin_state"] != CIF.TABLE:
        cat = array[0]
        attr = None
    else:
        cat = array[0]
        attr = array[1]
    # print('TOKEN',cat,attr,obj['_admin_state'] )
    return (
        setHeader(cat, attr, obj)
        if obj["_admin_state"] == CIF.TABLE
        else setCategory(cat, attr, obj)
    )


def setRowValue(tok, obj):
    """
    Parse mmCIF Value in Token or in Table: setRowValue or parseCat depending of context (CIF.TABLE or CIF.TOKEN)

    @param {Object} - `tok` a token composed of a type `type` and a value `v`.
    @param {Object} - `obj` the Data Structure.
    @returns {object} - The modified Data Structure.

    @author Jean-Christophe Taveau
    """
    # print('ROW_VALUE',tok['v'])
    obj_block = obj["_admin_datablock"]

    table = obj_block[obj["_admin_current"]]
    last = len(table["rows"]) - 1
    if len(table["rows"][last]) >= len(table["columns"]):
        table["rows"].append([])  # Add a new row in the table
        last += 1  # Update

    table["rows"][last].append(tok["v"])
    obj["_admin_next"] = [CIF.STRING, CIF.WORD, CIF.NUMBER, CIF.EOL, CIF.SEPARATOR]
    return obj


def setTokenValue(tok, obj):
    # print('VALUE',tok['v'])
    obj_block = obj["_admin_datablock"]
    # print(obj['_admin_current'],obj['_admin_token'],obj['_admin_next'],tok)
    if obj["_admin_token"] == None:
        obj_block[obj["_admin_current"]] = tok["v"]
    else:
        obj_block[obj["_admin_current"]][obj["_admin_token"]] = tok["v"]
    obj["_admin_current"] = None
    obj["_admin_token"] = None
    obj["_admin_next"] = [CIF.STRING, CIF.WORD, CIF.NUMBER, CIF.EOL, CIF.SEPARATOR]
    return obj


def parseValue(tok, obj):
    return (
        setRowValue(tok, obj)
        if obj["_admin_state"] == CIF.TABLE
        else setTokenValue(tok, obj)
    )


def parseTable(tok, obj):
    """
    * Parse mmCIF Table
    *
    * @param {Object} - `tok` a token composed of a type `type` and a value `v`.
    * @param {Object} - `obj` the Data Structure.
    * @returns {object} - The modified Data Structure.
    *
    * @author Jean-Christophe Taveau
    """
    obj["_admin_state"] = CIF.TABLE
    obj["_admin_next"] = [CIF.TOKEN]
    # print(obj['_admin_state'],'parseTable',tok)
    return obj


def parseDataBlock(tok, obj):
    """
    * Parse mmCIF DataBlock
    *
    * @param {Object} - `tok` a token composed of a type `type` and a value `v`.
    * @param {Object} - `obj` the Data Structure.
    * @returns {object} - The modified Data Structure.
    *
    * @author Jean-Christophe Taveau
    *
    """

    # print('new DB',tok['v'])
    id = tok["v"] if len(tok["v"]) > 1 else "default"
    obj["_admin_next"] = [CIF.TOKEN, CIF.TABLE]  # TOKEN, TABLE
    db = {"db_id": id}
    obj["datablocks"][id] = db  # .append(db)
    obj["_admin_datablock"] = db
    obj["_admin_current"] = None
    obj["_admin_token"] = None

    return obj


def parser(toks):
    """
    * Parsers for the following tokens:
    *  - NONE: 0 ,
    *  - SEPARATOR: 1,
    *  - COMMENT: 2,
    *  - DATABLOCK: 3,
    *  - TOKEN: 4,
    *  - TABLE: 5,
    *  - HEADER: 6,
    *  - STRING: 7,
    *  - WORD: 8,
    *  - NUMBER: 9
    *  - EOL: 10
    """

    indexes = [
        CIF.NONE,
        CIF.SEPARATOR,
        CIF.COMMENT,
        CIF.DATABLOCK,
        CIF.TOKEN,
        CIF.TABLE,
        CIF.HEADER,
        CIF.STRING,
        CIF.WORD,
        CIF.NUMBER,
        CIF.EOL,
        CIF.EOF,
    ]
    setters = [
        parseNothing,
        parseSeparator,
        parseComment,
        parseDataBlock,
        parseToken,
        parseTable,
        parseNothing,
        parseValue,
        parseValue,
        parseValue,
        parseEOL,
        parseEOL,
    ]

    model = {"_admin_next": [CIF.DATABLOCK], "_admin_state": CIF.NONE, "datablocks": {}}

    # print(toks)
    for tok in toks:
        if tok["type"] in model["_admin_next"]:
            idx = indexes.index(tok["type"])
            # print(model)
            setters[idx](tok, model)

    # print(tok,model['datablocks'])

    # Delete _admin_*
    del model["_admin_next"]
    del model["_admin_state"]
    del model["_admin_current"]
    del model["_admin_token"]
    del model["_admin_datablock"]

    return model["datablocks"]


# -----------------------------------------------
#
# Fast Parser using `polars`
# Works with STAR file (partial support of mmCIF)
#
# -----------------------------------------------


def parse_number(token: str) -> int | float | str:
    try:
        if re.fullmatch(r"[+-]?\d+", token):
            return int(token)
        return float(token)
    except ValueError:
        return str(token)


def polars_type(token: str) -> int | float | str:
    # 1. Integer check
    if re.fullmatch(r"[+-]?\d+", token):
        return pd.Int64Dtype()
    
    # 2. Float check (excluding "nan" / "inf" strings)
    try:
        f = float(token)
        if math.isfinite(f): 
            return pd.Float32Dtype()
    except ValueError:
        pass

    # 3. Boolean check
    if token.lower() in {"true", "false"}:
        return pd.BooleanDtype()

    # 4. Fallback to nullable String
    return pd.StringDtype()

def pandas_type(token: str) -> ExtensionDtype:
    # 1. Integer check
    if re.fullmatch(r"[+-]?\d+", token):
        return pd.Int64Dtype()
    
    # 2. Float check (excluding "nan" / "inf" strings)
    try:
        f = float(token)
        # if (f != f or abs(f) == float("inf")):  # optional: keeps "nan"/"inf" as StringDtype
        if math.isfinite(f): 
            return pd.Float32Dtype()
    except ValueError:
        pass

    # 3. Boolean check
    if token.lower() in {"true", "false"}:
        return pd.BooleanDtype()

    # 4. Fallback to nullable String
    return pd.StringDtype()

def tokenize_star_line(line: str) -> list[str]:
    """Split a STAR line into tokens while preserving quoted strings with spaces."""
    try:
        return shlex.split(line, posix=True)
    except ValueError:
        # Fallback if a line has an unclosed quote
        return line.split()


def parse_star_blocks(
    txt: str,
) -> tuple[dict[str, dict[str, Any]], dict[str, list[dict[str, Any]]]]:
    """Parse key-value data blocks and loop_ tables from a STAR file."""

    def flush_loop() -> None:
        nonlocal in_loop, loop_cols, loop_rows
        if current_block and in_loop and loop_cols:
            # 1. Create the dataframe from the csv-like block of text
            block = "\n".join(txt.splitlines()[loop_rows[0] : loop_rows[1] + 1])
            col_names = [col[1] for col in sorted(loop_cols)]
            df = pd.read_csv(
                StringIO(block),
                sep=r"\s+",
                header=None,
                names=col_names,
                dtype={k: v for k, v in zip(col_names, loop_schema)},
            )
            # 2. Convert to Polars for faster processing
            table = pl.from_pandas(df)
            print(type(df), type(table), loop_rows, col_names, loop_schema)
            # 3. Store the table in the loop_blocks dictionary
            existing = loop_blocks.setdefault(current_block, [])
            existing.extend([table])
            
        # 4.Reset loop state
        in_loop = False
        loop_cols = []
        loop_rows = [-1, -1]

    # Init
    kv_blocks: dict[str, dict[str, Any]] = {}
    loop_blocks: dict[str, list[dict[str, Any]]] = {}

    current_block: str | None = None
    in_loop = False
    loop_cols: list[tuple[int, str]] = []
    loop_rows: list[int, int] = [-1, -1]
    loop_schema: list[pd.Dtype] = []

    # Main loop
    for iline, raw_line in enumerate(txt.splitlines()):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            if in_loop:
                flush_loop()
            continue

        if line.startswith("data_"):
            flush_loop()
            current_block = line[5:].strip()
            kv_blocks.setdefault(current_block, {})
            print("New block", current_block)
            continue

        if current_block is None:
            continue

        if line.startswith("loop_"):
            flush_loop()
            in_loop = True
            col_idx = 0
            continue

        if in_loop:
            if line.startswith("_"):
                # If data rows already started and a new tag appears, flush previous loop
                if loop_rows[1] != -1:
                    flush_loop()
                    in_loop = True
                # New column heading
                parts = line.split()
                tag = parts[0].lstrip("_")
                loop_cols.append((col_idx, tag))
                # col_idx = int(parts[1].lstrip("#")) - 1 if len(parts) > 1 and parts[1].startswith("#") else len(loop_cols)
                col_idx += 1
                loop_rows[0] = iline + 1
            else:
                if loop_rows[1] == -1:
                    # Find out the datatypes for the first table row
                    loop_schema = [polars_type(tok) for tok in tokenize_star_line(line)]
                    print(loop_schema)
                loop_rows[1] = iline
        else:
            # Key/Value pair
            toks = tokenize_star_line(line)
            if len(toks) >= 2 and toks[0].startswith("_"):
                key = toks[0].lstrip("_")
                kv_blocks[current_block][key] = parse_number(toks[1].strip())

    flush_loop()
    return kv_blocks, loop_blocks
