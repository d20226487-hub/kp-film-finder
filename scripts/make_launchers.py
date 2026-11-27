"""Writes the double-click launchers as UTF-16 (with BOM) so Windows Script Host shows Cyrillic correctly on any system locale."""
import sys
from pathlib import Path

# usage: python scripts/make_launchers.py   (writes the .vbs files into the project root)
root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent.parent

START = r'''' Запускает KP Gap Finder в фоне (без окна терминала) и открывает его в браузере.
Option Explicit
Dim sh, fso, dir, url, py, i
Set sh = CreateObject("WScript.Shell")
Set fso = CreateObject("Scripting.FileSystemObject")
dir = fso.GetParentFolderName(WScript.ScriptFullName)
url = "http://127.0.0.1:8079"
py = dir & "\.venv\Scripts\python.exe"

If Not IsUp(url) Then
  If Not fso.FileExists(py) Then
    MsgBox "Не найдено окружение Python (.venv)." & vbCrLf & vbCrLf & _
      "Один раз выполните в папке проекта:" & vbCrLf & _
      "python -m venv .venv" & vbCrLf & _
      ".venv\Scripts\pip install -r requirements.txt", vbExclamation, "KP Gap Finder"
    WScript.Quit 1
  End If
  If Not fso.FolderExists(dir & "\data") Then fso.CreateFolder(dir & "\data")
  sh.CurrentDirectory = dir
  ' cmd is hidden (window style 0); server output goes to data\server.log
  sh.Run "cmd /c """"" & py & """ -m uvicorn app.main:app --host 127.0.0.1 --port 8079 > ""data\server.log"" 2>&1""", 0, False
  For i = 1 To 40
    WScript.Sleep 500
    If IsUp(url) Then Exit For
  Next
  If Not IsUp(url) Then
    MsgBox "Не удалось запустить KP Gap Finder." & vbCrLf & vbCrLf & _
      "Подробности в файле data\server.log." & vbCrLf & _
      "Возможно, порт 8079 занят другой программой.", vbCritical, "KP Gap Finder"
    WScript.Quit 1
  End If
End If

' /nobrowser: start (or keep) the server without opening a browser tab
If WScript.Arguments.Count = 0 Then
  sh.Run url
ElseIf LCase(WScript.Arguments(0)) <> "/nobrowser" Then
  sh.Run url
End If

Function IsUp(u)
  Dim h
  IsUp = False
  On Error Resume Next
  Set h = CreateObject("MSXML2.ServerXMLHTTP.6.0")
  h.setTimeouts 1000, 1000, 1000, 1000
  h.open "GET", u & "/healthz", False
  h.send
  If Err.Number = 0 Then IsUp = (h.status > 0)
  On Error GoTo 0
End Function
'''

STOP = r'''' Останавливает KP Gap Finder, запущенный на порту 8079.
Option Explicit
Dim sh, wmi, procs, p, n, cl
Set sh = CreateObject("WScript.Shell")
Set wmi = GetObject("winmgmts:\\.\root\cimv2")
Set procs = wmi.ExecQuery("SELECT * FROM Win32_Process WHERE Name = 'python.exe' OR Name = 'pythonw.exe'")
n = 0
For Each p In procs
  cl = "" & p.CommandLine
  If InStr(cl, "app.main:app") > 0 And InStr(cl, "8079") > 0 Then
    ' the venv launcher and the real python exit together, so one may already be gone
    On Error Resume Next
    p.Terminate
    On Error GoTo 0
    n = n + 1
  End If
Next
If n > 0 Then
  sh.Popup "KP Gap Finder остановлен.", 3, "KP Gap Finder", vbInformation
Else
  sh.Popup "KP Gap Finder не был запущен.", 3, "KP Gap Finder", vbInformation
End If
'''

for name, body in (("Запустить KP Gap Finder.vbs", START), ("Остановить KP Gap Finder.vbs", STOP)):
    # utf-16 = LE with BOM; newline="\r\n" converts each \n exactly once
    with open(root / name, "w", encoding="utf-16", newline="\r\n") as f:
        f.write(body)
    print("wrote", ascii(name))
