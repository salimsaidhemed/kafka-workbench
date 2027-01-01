; Inno Setup per-user x64 installer.
#ifndef AppVersion
  #error AppVersion must be supplied with /DAppVersion
#endif

[Setup]
AppId={{7840CF98-8BD5-4A26-AA0D-F9732B8F4EB4}
AppName=Kafka Workbench
AppVersion={#AppVersion}
AppPublisher=Kafka Workbench contributors
AppPublisherURL=https://github.com/salimsaidhemed/kafka-workbench
DefaultDirName={localappdata}\Programs\Kafka Workbench
DefaultGroupName=Kafka Workbench
PrivilegesRequired=lowest
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
OutputDir=..\artifacts
OutputBaseFilename=Kafka-Workbench-{#AppVersion}-windows-x64-setup
Compression=lzma2
SolidCompression=yes
WizardStyle=modern
SetupIconFile=..\build\branding\kafka-workbench.ico
UninstallDisplayIcon={app}\KafkaWorkbench.exe
CloseApplications=yes
RestartApplications=no

[Tasks]
Name: "desktopicon"; Description: "Create a desktop shortcut"; Flags: unchecked

[Files]
Source: "..\dist\KafkaWorkbench\*"; DestDir: "{app}"; Flags: ignoreversion recursesubdirs createallsubdirs

[Icons]
Name: "{group}\Kafka Workbench"; Filename: "{app}\KafkaWorkbench.exe"
Name: "{autodesktop}\Kafka Workbench"; Filename: "{app}\KafkaWorkbench.exe"; Tasks: desktopicon
