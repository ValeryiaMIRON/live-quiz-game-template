import { WebSocketServer, WebSocket } from 'ws';
import type {
    Player,
    Game,
    User,
    WSMessage,
    RegData,
    CreateGameData,
    JoinGameData,
    StartGameData,
    AnswerData,
} from './types.ts';

const PORT = process.env.PORT ? parseInt(process.env.PORT) : 3000;
const RESULT_SCREEN_DELAY_MS = 5000;
const ROOM_CODE_LENGTH = 6;
const BASE_POINTS = 1000;

const users = new Map<string, User>(); // name -> User
const games = new Map<string, Game>(); // gameId -> Game
const wsToUser = new Map<WebSocket, string>(); // ws -> userName

function generateId(): string {
    return Math.random().toString(36).substr(2, 9);
}

function generateCode(): string {
    return Math.random().toString(36).substr(2, ROOM_CODE_LENGTH).toUpperCase();
}

function generateUniqueGameCode(): string {
    let code = generateCode();
    const existingCodes = new Set(Array.from(games.values()).map(game => game.code));

    while (existingCodes.has(code)) {
        code = generateCode();
    }

    return code;
}

function findUserByWs(ws: WebSocket): User | undefined {
    const userName = wsToUser.get(ws);
    if (!userName) return undefined;
    return users.get(userName);
}

function validateQuestions(questions: CreateGameData['questions']): string | null {
    if (!Array.isArray(questions) || questions.length === 0) {
        return 'Questions must be a non-empty array';
    }

    for (let i = 0; i < questions.length; i += 1) {
        const q = questions[i];

        if (!q?.text || typeof q.text !== 'string') {
            return `Question ${i + 1}: text is required`;
        }

        if (!Array.isArray(q.options) || q.options.length !== 4) {
            return `Question ${i + 1}: options must contain exactly 4 items`;
        }

        const hasInvalidOption = q.options.some(option => typeof option !== 'string' || !option.trim());
        if (hasInvalidOption) {
            return `Question ${i + 1}: all options must be non-empty strings`;
        }

        if (!Number.isInteger(q.correctIndex) || q.correctIndex < 0 || q.correctIndex > 3) {
            return `Question ${i + 1}: correctIndex must be an integer from 0 to 3`;
        }

        if (!Number.isInteger(q.timeLimitSec) || q.timeLimitSec <= 0) {
            return `Question ${i + 1}: timeLimitSec must be a positive integer`;
        }
    }

    return null;
}

function sendMessage(ws: WebSocket, type: string, data: any) {
    ws.send(JSON.stringify({ type, data, id: 0 }));
}

function sendAuthRequiredError(ws: WebSocket) {
    sendMessage(ws, 'error', { message: 'You must register first' });
}

function broadcastToGame(gameId: string, type: string, data: any, excludeWs?: WebSocket) {
    const game = games.get(gameId);
    if (!game) return;
    game.players.forEach(player => {
        if (player.ws && player.ws !== excludeWs && player.ws.readyState === WebSocket.OPEN) {
            sendMessage(player.ws, type, data);
        }
    });
}

function serializePlayers(game: Game) {
    return game.players.map(player => ({
        name: player.name,
        index: player.index,
        score: player.score,
    }));
}

function getAnsweringPlayers(game: Game): Player[] {
    return game.players.filter(player => player.index !== game.hostId);
}

function buildQuestionPayload(game: Game) {
    const question = game.questions[game.currentQuestion];

    return {
        questionNumber: game.currentQuestion + 1,
        totalQuestions: game.questions.length,
        text: question.text,
        options: question.options,
        timeLimitSec: question.timeLimitSec,
    };
}

function sendCurrentQuestion(game: Game) {
    if (game.currentQuestion < 0 || game.currentQuestion >= game.questions.length) return;

    game.playerAnswers.clear();
    game.questionStartTime = Date.now();

    for (const player of game.players) {
        player.hasAnswered = false;
        player.answerTime = undefined;
        player.answeredCorrectly = false;
    }

    broadcastToGame(game.id, 'question', buildQuestionPayload(game));

    const question = game.questions[game.currentQuestion];
    if (game.questionTimer) {
        clearTimeout(game.questionTimer);
    }

    game.questionTimer = setTimeout(() => {
        finishCurrentQuestion(game.id);
    }, question.timeLimitSec * 1000);
}

function shouldFinishQuestionEarly(game: Game): boolean {
    const answeringPlayers = getAnsweringPlayers(game);
    if (answeringPlayers.length === 0) {
        return false;
    }

    return answeringPlayers.every(player => game.playerAnswers.has(player.index));
}

function finishCurrentQuestion(gameId: string) {
    const game = games.get(gameId);
    if (!game || game.status !== 'in_progress') return;

    const questionIndex = game.currentQuestion;
    if (questionIndex < 0 || questionIndex >= game.questions.length) return;

    if (game.questionTimer) {
        clearTimeout(game.questionTimer);
        game.questionTimer = undefined;
    }

    const question = game.questions[questionIndex];
    const startTime = game.questionStartTime ?? Date.now();
    const timeLimitMs = question.timeLimitSec * 1000;
    const basePoints = BASE_POINTS;

    const playerResults = game.players.map(player => {
        const answer = game.playerAnswers.get(player.index);
        const answered = Boolean(answer);
        const correct = answered && answer!.answerIndex === question.correctIndex;

        let pointsEarned = 0;
        if (correct) {
            const elapsedMs = Math.max(0, answer!.timestamp - startTime);
            const timeRemainingMs = Math.max(0, timeLimitMs - elapsedMs);
            pointsEarned = Math.floor(basePoints * (timeRemainingMs / timeLimitMs));
        }

        player.score += pointsEarned;
        player.hasAnswered = answered;
        player.answeredCorrectly = correct;

        return {
            name: player.name,
            answered,
            correct,
            pointsEarned,
            totalScore: player.score,
        };
    });

    // Host sees all player results; each player sees only their own result.
    for (const player of game.players) {
        if (!player.ws) continue;
        const isHost = player.index === game.hostId;
        const payload = {
            questionIndex,
            correctIndex: question.correctIndex,
            playerResults: isHost
                ? playerResults
                : playerResults.filter(r => r.name === player.name),
        };
        sendMessage(player.ws, 'question_result', payload);
    }

    setTimeout(() => broadcastToGame(game.id, 'update_players', serializePlayers(game)), 150);

    const hasNextQuestion = questionIndex + 1 < game.questions.length;
    if (hasNextQuestion) {
        game.currentQuestion += 1;
        setTimeout(() => {
            const freshGame = games.get(game.id);
            if (!freshGame || freshGame.status !== 'in_progress') return;
            sendCurrentQuestion(freshGame);
        }, RESULT_SCREEN_DELAY_MS);
        return;
    }

    game.status = 'finished';

    const sorted = [...game.players].sort((a, b) => b.score - a.score);
    let previousScore: number | null = null;
    let previousRank = 0;

    const scoreboard = sorted.map((player, idx) => {
        const rank = previousScore === player.score ? previousRank : idx + 1;
        previousScore = player.score;
        previousRank = rank;

        return {
            name: player.name,
            score: player.score,
            rank,
        };
    });

    // Give clients time to show the last question result before final scoreboard.
    setTimeout(() => {
        const freshGame = games.get(game.id);
        if (!freshGame || freshGame.status !== 'finished') return;

        broadcastToGame(game.id, 'game_finished', {
            scoreboard,
        });
    }, RESULT_SCREEN_DELAY_MS);
}

// WebSocket server
const wss = new WebSocketServer({ port: PORT });

console.log(`WebSocket server running on ws://localhost:${PORT}`);

wss.on('connection', (ws: WebSocket) => {
    console.log('New connection established');

    ws.on('message', (data: Buffer) => {
        try {
            const message: WSMessage = JSON.parse(data.toString());
            handleMessage(ws, message);
        } catch (error) {
            console.error('Invalid message format:', error);
            sendMessage(ws, 'error', { message: 'Invalid message format' });
        }
    });

    ws.on('close', () => {
        const userName = wsToUser.get(ws);
        if (userName) {
            wsToUser.delete(ws);
            handleDisconnect(userName);
        }
        console.log('Connection closed');
    });
});

function handleMessage(ws: WebSocket, message: WSMessage) {
    const { type, data } = message;
    console.log('Received message:', type, data);

    switch (type) {
        case 'reg':
            handleReg(ws, data as RegData);
            break;
        case 'create_game':
            handleCreateGame(ws, data as CreateGameData);
            break;
        case 'join_game':
            handleJoinGame(ws, data as JoinGameData);
            break;
        case 'start_game':
            handleStartGame(ws, data as StartGameData);
            break;
        case 'answer':
            handleAnswer(ws, data as AnswerData);
            break;
        default:
            sendMessage(ws, 'error', { message: 'Unknown message type' });
    }
}

function handleDisconnect(userName: string) {
    const user = users.get(userName);
    if (user) {
        user.ws = undefined;
    }

    for (const [gameId, game] of games) {
        const playerIndex = game.players.findIndex(player => player.name === userName);
        if (playerIndex !== -1) {
            const [removedPlayer] = game.players.splice(playerIndex, 1);
            game.playerAnswers.delete(removedPlayer.index);

            if (game.players.length === 0) {
                if (game.questionTimer) {
                    clearTimeout(game.questionTimer);
                }

                games.delete(gameId);
                continue;
            }

            broadcastToGame(gameId, 'update_players', serializePlayers(game));

            if (game.status === 'in_progress' && shouldFinishQuestionEarly(game)) {
                finishCurrentQuestion(game.id);
            }
        }
    }
}

function handleReg(ws: WebSocket, data: RegData) {
    const name = data?.name?.trim();
    const password = data?.password;

    if (!name || !password) {
        sendMessage(ws, 'reg', {
            name: name || '',
            index: '',
            error: true,
            errorText: 'Name and password are required',
        });
        return;
    }

    const existingUser = users.get(name);

    if (existingUser) {
        if (existingUser.password !== password) {
            sendMessage(ws, 'reg', {
                name,
                index: '',
                error: true,
                errorText: 'Wrong password',
            });
            return;
        }

        existingUser.ws = ws;
        wsToUser.set(ws, name);

        sendMessage(ws, 'reg', {
            name: existingUser.name,
            index: existingUser.index,
            error: false,
            errorText: '',
        });
        return;
    }

    const newUser: User = {
        name,
        password,
        index: generateId(),
        ws,
    };

    users.set(name, newUser);
    wsToUser.set(ws, name);

    sendMessage(ws, 'reg', {
        name: newUser.name,
        index: newUser.index,
        error: false,
        errorText: '',
    });
}

function handleCreateGame(ws: WebSocket, data: CreateGameData) {
    const user = findUserByWs(ws);
    if (!user) {
        sendAuthRequiredError(ws);
        return;
    }

    const validationError = validateQuestions(data?.questions);
    if (validationError) {
        sendMessage(ws, 'error', { message: validationError });
        return;
    }

    const hostPlayer: Player = {
        name: user.name,
        index: user.index,
        score: 0,
        ws,
    };

    const gameId = generateId();
    const code = generateUniqueGameCode();

    const game: Game = {
        id: gameId,
        code,
        hostId: user.index,
        questions: data.questions,
        players: [hostPlayer],
        currentQuestion: -1,
        status: 'waiting',
        playerAnswers: new Map(),
    };

    games.set(gameId, game);

    sendMessage(ws, 'game_created', {
        gameId,
        code,
    });

    broadcastToGame(gameId, 'update_players', serializePlayers(game));
}

function handleJoinGame(ws: WebSocket, _data: JoinGameData) {
    const user = findUserByWs(ws);
    if (!user) {
        sendAuthRequiredError(ws);
        return;
    }

    const code = _data?.code?.trim()?.toUpperCase();
    if (!code) {
        sendMessage(ws, 'error', { message: 'Game code is required' });
        return;
    }

    const game = Array.from(games.values()).find(g => g.code === code);
    if (!game) {
        sendMessage(ws, 'error', { message: 'Game not found' });
        return;
    }

    if (game.status !== 'waiting') {
        sendMessage(ws, 'error', { message: 'Game already started or finished' });
        return;
    }

    const alreadyInGame = game.players.some(player => player.index === user.index);
    if (!alreadyInGame) {
        const newPlayer: Player = {
            name: user.name,
            index: user.index,
            score: 0,
            ws,
        };

        game.players.push(newPlayer);
    } else {
        const existingPlayer = game.players.find(player => player.index === user.index);
        if (existingPlayer) {
            existingPlayer.ws = ws;
        }
    }

    sendMessage(ws, 'game_joined', {
        gameId: game.id,
    });

    broadcastToGame(game.id, 'player_joined', {
        playerName: user.name,
        playerCount: game.players.length,
    });

    broadcastToGame(game.id, 'update_players', serializePlayers(game));
}

function handleStartGame(ws: WebSocket, data: StartGameData) {
    const user = findUserByWs(ws);
    if (!user) {
        sendAuthRequiredError(ws);
        return;
    }

    const gameId = data?.gameId?.trim();
    if (!gameId) {
        sendMessage(ws, 'error', { message: 'gameId is required' });
        return;
    }

    const game = games.get(gameId);
    if (!game) {
        sendMessage(ws, 'error', { message: 'Game not found' });
        return;
    }

    if (game.hostId !== user.index) {
        sendMessage(ws, 'error', { message: 'Only host can start the game' });
        return;
    }

    if (game.status !== 'waiting') {
        sendMessage(ws, 'error', { message: 'Game already started or finished' });
        return;
    }

    if (game.questions.length === 0) {
        sendMessage(ws, 'error', { message: 'Game has no questions' });
        return;
    }

    game.status = 'in_progress';
    game.currentQuestion = 0;
    sendCurrentQuestion(game);
}

function handleAnswer(ws: WebSocket, _data: AnswerData) {
    const user = findUserByWs(ws);
    if (!user) {
        sendAuthRequiredError(ws);
        return;
    }

    const gameId = _data?.gameId?.trim();
    if (!gameId) {
        sendMessage(ws, 'error', { message: 'gameId is required' });
        return;
    }

    const game = games.get(gameId);
    if (!game) {
        sendMessage(ws, 'error', { message: 'Game not found' });
        return;
    }

    if (game.status !== 'in_progress') {
        sendMessage(ws, 'error', { message: 'Game is not in progress' });
        return;
    }

    const currentQuestionIndex = game.currentQuestion;
    if (_data.questionIndex !== currentQuestionIndex) {
        sendMessage(ws, 'error', { message: 'Answer for wrong question index' });
        return;
    }

    const currentQuestion = game.questions[currentQuestionIndex];
    if (!currentQuestion) {
        sendMessage(ws, 'error', { message: 'Current question not found' });
        return;
    }

    if (!Number.isInteger(_data.answerIndex) || _data.answerIndex < 0 || _data.answerIndex > 3) {
        sendMessage(ws, 'error', { message: 'answerIndex must be integer from 0 to 3' });
        return;
    }

    const player = game.players.find(p => p.index === user.index);
    if (!player) {
        sendMessage(ws, 'error', { message: 'Player is not in this game' });
        return;
    }

    if (player.index === game.hostId) {
        sendMessage(ws, 'error', { message: 'Host cannot answer questions' });
        return;
    }

    if (game.playerAnswers.has(player.index)) {
        sendMessage(ws, 'answer_accepted', { questionIndex: currentQuestionIndex });
        return;
    }

    game.playerAnswers.set(player.index, {
        answerIndex: _data.answerIndex,
        timestamp: Date.now(),
    });

    sendMessage(ws, 'answer_accepted', {
        questionIndex: currentQuestionIndex,
    });

    if (shouldFinishQuestionEarly(game)) {
        setTimeout(() => finishCurrentQuestion(game.id), 150);
    }
}