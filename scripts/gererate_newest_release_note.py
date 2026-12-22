action_map = {
    "feat": "New features",
    "fix": "Bug fixes",
    "perf": "Performance improvements",
    "docs": "Documentation",
    "refactor": "Refactorings",
    "style": "Style",
    "test": "Tests",
    "chore": "Maintenance",
    "ci": "CI",
    "revert": "Reverted",
    "breaking change": "Breaking Changes",
}


with open("CHANGELOG.md", encoding="utf-8") as f:
    in_release = False
    has_content = False
    category = None
    for line in f:
        line = line.rstrip("\n")
        if line.startswith("## "):
            if in_release:
                break
            in_release = True
            continue
        if not in_release or not line.strip():
            continue
        if line.startswith("- "):
            category = action_map.get(line[2:].strip().strip("*").lower())
            if category:
                if has_content:
                    print()
                line = f"## {category}"
        elif category:
            line = line.removeprefix("    ")
        print(line)
        has_content = True
