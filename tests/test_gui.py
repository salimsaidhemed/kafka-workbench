"""GUI regression tests, executed only when a graphical Tk display is available.

No Kafka connection is made.
"""
import sys
import tkinter as tk
from tkinter import ttk
import unittest
import threading
import time
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from app import Workbench


def descendants(widget):
    for child in widget.winfo_children():
        yield child
        yield from descendants(child)


class GUIRegressionTests(unittest.TestCase):
    def setUp(self):
        try:
            self.root=tk.Tk()
        except tk.TclError as exc:
            self.skipTest(f"Graphical Tk display unavailable: {exc}")
        self.addCleanup(self.root.destroy)
        self.app=Workbench(self.root)
        self.root.geometry("900x520")
        self.root.update()

    def test_short_window_keeps_text_editor_and_footer(self):
        app=self.app
        for mode in ("Consumer","Producer"):
            app.mode.set(mode)
            self.root.update()
        # The child retains its requested height, regardless of viewport height.
        self.assertGreaterEqual(app.payload.winfo_height(), app.payload.winfo_reqheight())
        app.session_canvas.yview_moveto(1)
        self.root.update()
        self.assertTrue(app.payload.winfo_ismapped())
        self.assertLessEqual(app.payload.winfo_rooty()+app.payload.winfo_height(),
            app.session_canvas.winfo_rooty()+app.session_canvas.winfo_height()+18)
        for button in (app.edit_btn, app.send_btn):
            self.assertTrue(button.winfo_ismapped())
            self.assertLessEqual(button.winfo_rooty()+button.winfo_height(),
                self.root.winfo_rooty()+self.root.winfo_height())
        app.payload.delete("1.0","end")
        app.payload.insert("1.0","test")
        self.assertEqual(app.payload.get("1.0","end-1c"),"test")

    def test_worker_posts_events_for_main_thread(self):
        app=self.app
        ui_thread=threading.get_ident()
        worker_thread=[]
        def action():
            worker_thread.append(threading.get_ident())
            app.post("status","Worker completed")
        app.start_worker("metadata",action,app.security)
        self.assertIsNotNone(app.worker)
        deadline=time.monotonic()+3
        while app.busy and time.monotonic()<deadline:
            self.root.update()
            time.sleep(.02)
        self.assertFalse(app.busy)
        self.assertEqual(len(worker_thread),1)
        self.assertNotEqual(worker_thread[0],ui_thread)
        self.assertEqual(app.status.get(),"Worker completed")

    def test_branding_and_native_menu_created(self):
        self.assertEqual(self.app.app_icon.width(),64)
        self.assertGreaterEqual(self.app.menu.index("end"),1)

    def test_expanded_editor_applies_without_sending(self):
        app=self.app
        with patch.object(app.producer,"send") as send:
            app.edit_message()
            self.root.update()
            dialog=next(x for x in self.root.winfo_children() if isinstance(x,tk.Toplevel))
            children=list(descendants(dialog))
            editor=next(x for x in children if isinstance(x,tk.Text))
            editor.delete("1.0","end")
            editor.insert("1.0","plain text message")
            validate=next(x for x in children if isinstance(x,ttk.Checkbutton))
            if app.json_mode.get():
                validate.invoke()
            use=next(x for x in children if isinstance(x,ttk.Button) and x.cget("text")=="Use message")
            use.invoke()
            self.root.update()
            self.assertEqual(app.payload.get("1.0","end-1c"),"plain text message")
            self.assertFalse(app.json_mode.get())
            send.assert_not_called()


if __name__=="__main__":
    unittest.main()
