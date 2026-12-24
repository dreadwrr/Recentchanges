Last updated: 12/20/2026 <br>
v6.8 released! <br>
Updated hybrid analysis <br>
Previous searches now encrypted in database eliminating the need for folders <br><br>

A linux version also available at https://github.com/dreadwrr/Recentchanges-Linux <br><br>
![Alt text](https://i.imgur.com/yNnttmU.png) ![Alt text](https://i.imgur.com/gqbO4HB.png) <br><br>
Windows 10 11 File search application using powershell with Hybrid analysis and MFT search <br>

Sqlcipher for secure database storage <br>
Python mftparser package now used for mft features <br>
Scientific calculator with mpmath and gmpy2 <br>
Python watchdog package <br>
Save encrypted notes <br>
Checks for hash collisions when using md5 <br>
Quick commands displays saved commands for easy reference <br>

Build a system profile to compare during hybrid analysis as well as a system index scan <br><br>


requirements: Gpg4win installation or custom local GPG. <br><br>

Featuring full commandline support using Add to path from settings button<br><br>

commands: <br>
./recentchanges <br>
./recentchanges search <br>
./recentchanges reset <br>
./recentchanges query <br>
<br>
if encountering gpg key issues or some other problem try recentchanges reset. Which can be added to path from setup button <br><br>
Can be used with system python or one step pyinstall build. A windows setup version is available if python isnt installed. <br>

## Recentchanges
Find information about the types of files and their changes while doing a file search. What are the cache files or system files to find out what is important and what is not. A system index can be made and compared during hybrid analysis. It can also be scanned independently with scan IDX to catch files that have a different checksum but same modified or faked modified time. <br>

Find files by extension or using a new feature find new files fast with a drive index that is stored in a .gpg cache file and loaded into memory. <br><br>

## Troubleshooting

This applies to GPG4Win <br>
"The application failed to start because no qt platform plugin <br>
could be initialized. Reinstalling the application m ay fix this <br>
problem." <br>
When opening the app if it says cannot open instance of qt and then no pinentry it is a condition in windows where the agent wasnt fully activated and can be resovled with: <br>
from in Kleopatra - Tools - Restart Background Processes <br>
or <br>
from powershell: <br>
gpgconf --kill gpg-agent <br>
gpg-agent --daemon & <br><br>

Below is with python installed if you dont have python installed there is a Windows setup version available <br>

# Installation
make a venv if preferred <br>
pip install -r requirements.txt <br>
python main.py <br><br>
may require packages requests, packaging<br>

# Pyinstaller instructions <br>
remove old dist folder <br>
create a venv <br>
python -m venv .venv <br>
.\\.venv\Scripts\Activate.ps1 <br>
python -m pip install --upgrade pip <br>
pip install -r requirements.txt <br>
pip install pyinstaller <br>
pyinstaller main.spec <br><br>
copy _internal and main from in dist folder to app folder <br>
<br>
also to use the commandline with main edit bat files recentchanges.bat or rnt.bat. <br>
remove python and change src\set_recent_helper.py to main in two places <br>
or <br>
copy the .bat files from the pyinstaller repo <br><br>

Things to do after installation. Recommend installing notepad++ and changing dspEDITOR to notepad++ <br><br>
For faster results upgrade to powershell 7 or use pwrshell = false to use python.
found that using pwsh.exe and powershell 7 there is a speed increase from powershell.exe which uses the old .net framework from powershell 5. So the time decreases from 30 seconds to 15 seconds for the search
python is 5 seconds and can be used with pwrshell = false in config

further pyinstall documentation https://github.com/dreadwrr/Recent-Pyinstaller<br>
which is just updating the .bat files to point to the executable <br><br>

# Nuitka instruction <br>

This can be built with nuitka to produce a single binary that extracts at runtime

pip install nuitka <br>

```
python -m nuitka --onefile --output-filename=main.exe `
--onefile-tempdir-spec="{TEMP}\onefile_{PID}_YD1fmvHJ_Qc" `
--remove-output --enable-plugin=pyside6 `
--noinclude-qt-plugins=printsupport `
--include-qt-plugins=sensible,platforms,sqldrivers,multimedia `
--windows-icon-from-ico=Resources\recentchanges.ico `
--windows-uac-admin `
--jobs=4 main.py
```

move main.exe to app install, remove main.dist and main.build.

There is an alternative to using onefile above --standalone which would put the output into main.dist folder. However it is not as organized as pyinstaller onedir. This can be overcome with adding a symlink in app install to main.dist.

first ln 3821 in main.py add another .parent as well as configfunctions.py ln 22 add another .parent. <br><br>
```
nuitka main.py --mode=standalone --enable-plugin='pyside6' `
--remove-output --include-qt-plugins=sqldrivers,multimedia `
--windows-icon-from-ico=Resources\recentchanges.ico `
--windows-uac-admin `
--include-package=magic
```

manually copy contents of .venv\lib\site-packages\magic to main.dist\magic <br>
create a symlink to the executable in app install with command prompt: <br>
mklink "appinstall\main" "appinstall\main.dist\main.exe" <br><br>


##
To enable ansi text in powershell try the following command <br>
Set-ItemProperty HKCU:\Console VirtualTerminalLevel -Type DWORD 1<br>

Ntfstools can be used for Mft saving, also can use the sleuth kit icat if placed in \bin <br>
See required tsk files https://drive.google.com/file/d/16suEa4ohxFHdAlGsuTKjW_EgdweF9O1x/view?usp=sharing <br>
order is: icat\fstat then ntfstools and other can be removed <br><br>

[![Alt text](https://i.imgur.com/AsFuFe0.png) <br>

windows ui file https://drive.google.com/file/d/1DAHvPq4yqNQNxdVmFLM0SyX5lRF2Qs72/view?usp=sharing <br>
alarm clock ui https://github.com/dreadwrr/pyqtalarm <br>
Check out my mft parser parsec CLI [source]( https://github.com/dreadwrr/mft_parsec) <br>

for more information and updates about recentchanges see [manual](https://docs.google.com/document/d/1EJAKd1v41LTLN74eXHf5N_BdvGYlfU5Ai8oWBDSGeho/edit?tab=t.0) <br><br>
mft sources <br>
omerbenamram mft dump and python hooks <br>
Eric Zimmerman MFTECmd <br>
thewhiteninja ntfstools <br>
brian carrier the sleuthkit (tsk) <br>
ignacioj/mftf github <br>

![Alt text](https://i.imgur.com/bUOpqEl.png) 
