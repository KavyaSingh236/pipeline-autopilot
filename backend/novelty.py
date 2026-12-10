"""Compare semantic operation/field footprints, ignoring indices and counts."""
def footprint(signature):
    return {(op, field) for op, field, *_ in signature}

def similar(signature, history, threshold=.6):
    a=footprint(signature)
    return any(len(a & b)/len(a | b)>=threshold for h in history if (b:=footprint(h)) and a)
