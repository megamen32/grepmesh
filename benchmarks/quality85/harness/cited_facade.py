#!/usr/bin/env python3
"""Equal copyable citations for physically delivered source windows, both engines."""
from compact_facade import CompactFacade, v1


class CitedFacade(CompactFacade):
    def physical(self, relative, lines, start, end):
        result = super().physical(relative, lines, start, end)
        # Only this exact span was delivered. Omitted hits never receive citations.
        result['citation'] = f"{result['path']}:{start}-{end}"
        return result


if __name__ == '__main__':
    v1.Facade = CitedFacade
    v1.main()
