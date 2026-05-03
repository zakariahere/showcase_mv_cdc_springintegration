import { joinSession } from "@github/copilot-sdk/extension";
import { execFile } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";

const execFileAsync = promisify(execFile);
const MAX_DURATION_SECONDS = 120;
const DEFAULT_DURATION_SECONDS = clampDuration(
    Number.parseInt(process.env.COPILOT_VTT_DURATION_SECONDS ?? "10", 10),
);
const TRIGGER_KEYWORD = (process.env.COPILOT_VTT_TRIGGER ?? "/voice").trim() || "/voice";
const FFMPEG_BINARY = process.env.COPILOT_VTT_FFMPEG_PATH ?? "ffmpeg";
const WHISPER_BINARY = process.env.COPILOT_VTT_WHISPER_CMD ?? "whisper-cli";
const WHISPER_MODEL_PATH = process.env.COPILOT_VTT_MODEL_PATH;
const MIC_DEVICE = process.env.COPILOT_VTT_MIC_DEVICE;

const session = await joinSession({
    tools: [
        {
            name: "voice_to_text_transcribe_microphone",
            description:
                "Record from microphone and return English transcription using local offline whisper-compatible backend.",
            parameters: {
                type: "object",
                properties: {
                    durationSeconds: {
                        type: "integer",
                        minimum: 1,
                        maximum: MAX_DURATION_SECONDS,
                        description:
                            "How long to record from microphone before transcription.",
                    },
                },
            },
            handler: async (args) => {
                const durationSeconds = clampDuration(
                    Number.parseInt(String(args?.durationSeconds ?? DEFAULT_DURATION_SECONDS), 10),
                );
                await session.log(
                    `Voice capture started (${durationSeconds}s).`,
                    { ephemeral: true },
                );
                const transcript = await transcribeFromMicrophone(durationSeconds);
                await session.log("Voice transcription completed.", { ephemeral: true });
                return transcript;
            },
        },
    ],
    hooks: {
        onUserPromptSubmitted: async (input) => {
            if (!input.prompt.includes(TRIGGER_KEYWORD)) {
                return;
            }

            await session.log(
                `Detected voice trigger "${TRIGGER_KEYWORD}". Recording microphone input...`,
                { ephemeral: true },
            );

            const transcript = await transcribeFromMicrophone(DEFAULT_DURATION_SECONDS);
            const modifiedPrompt = replaceAllOccurrences(
                input.prompt,
                TRIGGER_KEYWORD,
                transcript,
            ).trim();

            return {
                modifiedPrompt: modifiedPrompt.length > 0 ? modifiedPrompt : transcript,
            };
        },
    },
});

function clampDuration(value) {
    if (!Number.isInteger(value) || value < 1 || value > MAX_DURATION_SECONDS) {
        throw new Error(
            `durationSeconds must be an integer between 1 and ${MAX_DURATION_SECONDS}.`,
        );
    }
    return value;
}

async function transcribeFromMicrophone(durationSeconds) {
    const tempDir = await mkdtemp(path.join(os.tmpdir(), "copilot-vtt-"));
    const audioPath = path.join(tempDir, "speech.wav");
    const transcriptionBasePath = path.join(tempDir, "speech");

    try {
        await captureMicrophoneAudio(audioPath, durationSeconds);
        return await runWhisperTranscription(audioPath, transcriptionBasePath);
    } finally {
        await rm(tempDir, { recursive: true, force: true });
    }
}

async function captureMicrophoneAudio(audioPath, durationSeconds) {
    const args = getMicrophoneCaptureArgs(audioPath, durationSeconds);
    try {
        await execFileAsync(FFMPEG_BINARY, args, {
            timeout: (durationSeconds + 15) * 1000,
            maxBuffer: 20 * 1024 * 1024,
        });
    } catch (error) {
        const message = extractExecErrorMessage(error);
        throw new Error(
            `Microphone capture failed. Verify ffmpeg installation and mic device configuration. Details: ${message}`,
        );
    }
}

function getMicrophoneCaptureArgs(audioPath, durationSeconds) {
    const normalizedDuration = String(durationSeconds);

    if (process.platform === "win32") {
        const device = MIC_DEVICE ? `audio=${MIC_DEVICE}` : "audio=default";
        return [
            "-y",
            "-f",
            "dshow",
            "-t",
            normalizedDuration,
            "-i",
            device,
            "-ac",
            "1",
            "-ar",
            "16000",
            audioPath,
        ];
    }

    if (process.platform === "darwin") {
        const device = MIC_DEVICE ?? ":0";
        return [
            "-y",
            "-f",
            "avfoundation",
            "-t",
            normalizedDuration,
            "-i",
            device,
            "-ac",
            "1",
            "-ar",
            "16000",
            audioPath,
        ];
    }

    const device = MIC_DEVICE ?? "default";
    return [
        "-y",
        "-f",
        "pulse",
        "-t",
        normalizedDuration,
        "-i",
        device,
        "-ac",
        "1",
        "-ar",
        "16000",
        audioPath,
    ];
}

async function runWhisperTranscription(audioPath, transcriptionBasePath) {
    if (!WHISPER_MODEL_PATH) {
        throw new Error(
            "COPILOT_VTT_MODEL_PATH is required and must point to a local Whisper model file.",
        );
    }

    const args = [
        "-m",
        WHISPER_MODEL_PATH,
        "-f",
        audioPath,
        "-l",
        "en",
        "-otxt",
        "-of",
        transcriptionBasePath,
    ];

    try {
        await execFileAsync(WHISPER_BINARY, args, {
            timeout: 5 * 60 * 1000,
            maxBuffer: 20 * 1024 * 1024,
        });
    } catch (error) {
        const message = extractExecErrorMessage(error);
        throw new Error(
            `Local transcription failed. Verify COPILOT_VTT_WHISPER_CMD and COPILOT_VTT_MODEL_PATH. Details: ${message}`,
        );
    }

    const txtPath = `${transcriptionBasePath}.txt`;
    const transcript = (await readFile(txtPath, "utf8")).trim();
    if (!transcript) {
        throw new Error("Transcription completed but produced empty output.");
    }
    return transcript;
}

function replaceAllOccurrences(value, target, replacement) {
    return value.split(target).join(replacement);
}

function extractExecErrorMessage(error) {
    const stderr = typeof error?.stderr === "string" ? error.stderr.trim() : "";
    const stdout = typeof error?.stdout === "string" ? error.stdout.trim() : "";
    if (stderr) return stderr;
    if (stdout) return stdout;
    if (typeof error?.message === "string") return error.message;
    return "Unknown process execution error.";
}
