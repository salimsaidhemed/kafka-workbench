"""Desktop entrypoint: collect safe local startup diagnostics even if Qt import fails."""
from __future__ import annotations

import sys
from runtime import record_startup_failure


def main() -> int:
    try:
        # Keep UI imports here so a broken native library is reportable.
        import app
        return app.main()
    except Exception as exc:
        try:
            path=record_startup_failure(exc)
            detail=f"Local startup diagnostics: {path}"
        except Exception:
            detail="Could not write local startup diagnostics."
        if "--smoke-test" not in sys.argv and "--smoke-test-gui" not in sys.argv:
            msg=f"Kafka Workbench could not start ({type(exc).__name__}).\n\n{detail}"
            if sys.platform=="win32":
                try:
                    import ctypes
                    ctypes.windll.user32.MessageBoxW(None,msg,"Kafka Workbench",0x10)
                except Exception:
                    pass
            elif sys.stderr is not None:
                print(msg,file=sys.stderr)
        elif sys.stderr is not None:
            print(f"Startup smoke test failed: {type(exc).__name__}. {detail}",file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
