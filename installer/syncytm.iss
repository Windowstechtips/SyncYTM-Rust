#ifndef MyAppVersion
  #define MyAppVersion "1.4.2"
#endif

[Setup]
AppId={{8D6D8F3A-6A5F-4E91-9A3B-5C3D2E1F0A9B}
AppName=SyncYTM
AppVersion={#MyAppVersion}
AppPublisher=Windowstechtips
AppPublisherURL=https://github.com/Windowstechtips/SyncYTM-Rust
AppSupportURL=https://github.com/Windowstechtips/SyncYTM-Rust/issues
AppUpdatesURL=https://github.com/Windowstechtips/SyncYTM-Rust/releases
DefaultDirName={localappdata}\Programs\SyncYTM
DefaultGroupName=SyncYTM
AllowNoIcons=yes
PrivilegesRequired=lowest
PrivilegesRequiredOverridesAllowed=dialog
OutputDir=..\dist
OutputBaseFilename=SyncYTM-Setup-windows-x64
Compression=lzma2
SolidCompression=yes
WizardStyle=modern
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
CloseApplications=yes
RestartApplications=yes
UninstallDisplayIcon={app}\syncytm-native.exe
SetupIconFile=..\assets\icon.ico

[Languages]
Name: "english"; MessagesFile: "compiler:Default.isl"

[Tasks]
Name: "desktopicon"; Description: "{cm:CreateDesktopIcon}"; GroupDescription: "{cm:AdditionalIcons}"

[Files]
Source: "..\target\release\syncytm-native.exe"; DestDir: "{app}"; Flags: ignoreversion

[Icons]
Name: "{group}\SyncYTM"; Filename: "{app}\syncytm-native.exe"; Comment: "SyncYTM Native Audio Client"
Name: "{group}\Uninstall SyncYTM"; Filename: "{uninstallexe}"
Name: "{autodesktop}\SyncYTM"; Filename: "{app}\syncytm-native.exe"; Tasks: desktopicon; Comment: "SyncYTM Native Audio Client"

[Run]
Filename: "{app}\syncytm-native.exe"; Description: "{cm:LaunchProgram,SyncYTM}"; Flags: nowait postinstall skipifsilent
