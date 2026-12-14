//go:build linux || windows

package provider

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func gamePaths(paths map[int]string) func(int) (string, error) {
	return func(pid int) (string, error) {
		if p, ok := paths[pid]; ok {
			return p, nil
		}
		return "", errors.New("no such process")
	}
}

func TestAGameOnTheGPUIsItsOwnersEvenWhenKairoComesFirstAndUsesMostOfTheSMs(t *testing.T) {
	sm := "16"
	paths := map[int]string{
		2804:  `C:\Users\me\AppData\Local\Discord\app-1.0\Discord.exe`,
		5960:  `D:\SteamLibrary\steamapps\common\Mount & Blade II Bannerlord\bin\Win64_Shipping_Client\TaleWorlds.MountAndBlade.Launcher.exe`,
		17012: `C:\Program Files\NVIDIA Corporation\NVIDIA app\CEF\NVIDIA Overlay.exe`,
	}
	p := ownerGPU(&OwnerUse{KairoFirst: true, GamePath: gamePaths(paths)}, &sm)
	snap, err := p.Observe(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	claims := ownerClaims(snap)
	if len(claims) != 1 || !strings.Contains(string(claims[0].Evidence), `"source":"game"`) || !strings.Contains(string(claims[0].Evidence), "Bannerlord") {
		t.Fatalf("a Steam game drawing on the GPU at 16%% of its SMs, with kairo_first: %+v", claims)
	}
}

func TestDesktopUseIsNotAGameAndKairoFirstStillKeepsTheGPU(t *testing.T) {
	sm := "16"
	paths := map[int]string{
		2804:  `C:\Users\me\AppData\Local\Discord\app-1.0\Discord.exe`,
		5960:  `C:\Program Files\Google\Chrome\Application\chrome.exe`,
		17012: `C:\Program Files\NVIDIA Corporation\NVIDIA app\CEF\NVIDIA Overlay.exe`,
	}
	p := ownerGPU(&OwnerUse{KairoFirst: true, GamePath: gamePaths(paths)}, &sm)
	snap, err := p.Observe(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if claims := ownerClaims(snap); len(claims) != 0 {
		t.Fatalf("a browser drawing on the GPU, with kairo_first: %+v", claims)
	}
}

func TestGamesAreIgnoredWhenAskedAndFoundUnderTheOwnersOwnPaths(t *testing.T) {
	sm := "16"
	paths := map[int]string{5960: `E:\Games\MyGame\MyGame.exe`}
	ignored := ownerGPU(&OwnerUse{KairoFirst: true, IgnoreGames: true, GamePath: gamePaths(map[int]string{5960: `D:\SteamLibrary\steamapps\common\X\x.exe`})}, &sm)
	if snap, err := ignored.Observe(context.Background()); err != nil || len(ownerClaims(snap)) != 0 {
		t.Fatalf("a game with ignore_games: %+v %v", ownerClaims(snap), err)
	}
	unknown := ownerGPU(&OwnerUse{KairoFirst: true, GamePath: gamePaths(paths)}, &sm)
	if snap, err := unknown.Observe(context.Background()); err != nil || len(ownerClaims(snap)) != 0 {
		t.Fatalf("a game outside the known game folders: %+v %v", ownerClaims(snap), err)
	}
	listed := ownerGPU(&OwnerUse{KairoFirst: true, GamePaths: []string{`E:\Games\`}, GamePath: gamePaths(paths)}, &sm)
	if snap, err := listed.Observe(context.Background()); err != nil || len(ownerClaims(snap)) != 1 {
		t.Fatalf("a game under game_paths: %+v %v", ownerClaims(snap), err)
	}
	disabled := ownerGPU(&OwnerUse{Disabled: true, GamePath: gamePaths(map[int]string{5960: `D:\SteamLibrary\steamapps\common\X\x.exe`})}, &sm)
	if snap, err := disabled.Observe(context.Background()); err != nil || len(ownerClaims(snap)) != 0 {
		t.Fatalf("a game with owner use disabled: %+v %v", ownerClaims(snap), err)
	}
}

func TestLaunchersAndToolsInGameFoldersAreNotGames(t *testing.T) {
	sm := "16"
	for _, path := range []string{
		`C:\Program Files (x86)\Epic Games\Launcher\Portal\Binaries\Win64\EpicGamesLauncher.exe`,
		`C:\Riot Games\Riot Client\RiotClientServices.exe`,
		`D:\SteamLibrary\steamapps\common\wallpaper_engine\wallpaper64.exe`,
		`C:\Program Files (x86)\Steam\steamapps\common\SteamVR\bin\win64\vrmonitor.exe`,
	} {
		p := ownerGPU(&OwnerUse{KairoFirst: true, GamePath: gamePaths(map[int]string{5960: path})}, &sm)
		if snap, err := p.Observe(context.Background()); err != nil || len(ownerClaims(snap)) != 0 {
			t.Fatalf("%s taken for a game: %+v %v", path, ownerClaims(snap), err)
		}
	}
	own := ownerGPU(&OwnerUse{KairoFirst: true, IgnoreGamePaths: []string{`steamapps\common\MyTool\`}, GamePath: gamePaths(map[int]string{5960: `D:\SteamLibrary\steamapps\common\MyTool\tool.exe`})}, &sm)
	if snap, err := own.Observe(context.Background()); err != nil || len(ownerClaims(snap)) != 0 {
		t.Fatalf("a tool under ignore_game_paths taken for a game: %+v %v", ownerClaims(snap), err)
	}
}

func TestAGameOwnsTheGPUOnlyWhileItDrawsOrItsOwnerIsAtTheMachine(t *testing.T) {
	input := filepath.Join(t.TempDir(), "input.json")
	c := &testClock{now: time.Now()}
	sm := "-"
	paths := map[int]string{5960: `D:\SteamLibrary\steamapps\common\Some Game\game.exe`}
	p := ownerGPU(&OwnerUse{KairoFirst: true, InputFile: input, Now: c.read, GamePath: gamePaths(paths)}, &sm)
	if snap := c.readings(t, p, &sm, input, 30*time.Minute, "-"); len(ownerClaims(snap)) != 0 {
		t.Fatalf("a game left idle, its owner away: %+v", ownerClaims(snap))
	}
	if snap := c.readings(t, p, &sm, input, 30*time.Minute, "12"); len(ownerClaims(snap)) != 1 {
		t.Fatalf("a game drawing: %+v", ownerClaims(snap))
	}
	if snap := c.readings(t, p, &sm, input, 30*time.Minute, "-", "-"); len(ownerClaims(snap)) != 1 {
		t.Fatalf("a game that drew seconds ago: %+v", ownerClaims(snap))
	}
	c.now = c.now.Add(3 * time.Minute)
	if snap := c.readings(t, p, &sm, input, 30*time.Minute, "-"); len(ownerClaims(snap)) != 0 {
		t.Fatalf("a game idle for minutes, its owner away: %+v", ownerClaims(snap))
	}
	if snap := c.readings(t, p, &sm, input, time.Minute, "-"); len(ownerClaims(snap)) != 1 {
		t.Fatalf("a game idle, its owner at the machine: %+v", ownerClaims(snap))
	}
}
