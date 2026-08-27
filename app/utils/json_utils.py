def extract_json_array(text: str):
    stack = []
    start = None

    for i, ch in enumerate(text):
        if ch == "[":
            if start is None:
                start = i
            stack.append("[")
        elif ch == "]":
            if stack:
                stack.pop()
                if not stack:
                    return text[start:i + 1]

    return None
