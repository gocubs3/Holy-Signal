--!optimize 2
local RunService = game:GetService("RunService")

export type Callback<T...> = (T...) -> ...any
export type Disconnect = () -> ()

export type Signal<T...> = {
	Fire: (T...) -> (),
	Once: (callback: Callback<T...>) -> Disconnect,
	Wait: (timeout: number?) -> T...,
	On: (callback: Callback<T...>) -> Disconnect,
	DisconnectAll: () -> (),
}

local YIELD_TIMEOUT = false

local workerThreads: { thread } = {}
local currentThreadIndex = 0

local threadsTimeStarted: { [thread]: number } = {}
local threadsTimeoutDuration: { [thread]: number } = {}

local function pushThread(thread: thread)
	currentThreadIndex += 1
	workerThreads[currentThreadIndex] = thread
end

local function popThread(): thread
	local thread = workerThreads[currentThreadIndex]

	workerThreads[currentThreadIndex] = nil
	currentThreadIndex -= 1

	return thread
end

local function runCallback<T...>(callback: Callback<T...>, thread: thread, ...: any)
	callback(...)
	pushThread(thread)
end

local function createWorker()
	while true do
		runCallback(coroutine.yield())
	end
end

local function createWorkerThread(): thread
	local workerThread = coroutine.create(createWorker)
	coroutine.resume(workerThread)

	return workerThread
end

local function recycleWorkerThread(): thread
	if currentThreadIndex == 0 then
		return createWorkerThread()
	end

	return popThread()
end

local function updateYieldingThreads()
	local currentTime = os.clock()

	for thread, timeStarted in threadsTimeStarted do
		local timeoutDuration = threadsTimeoutDuration[thread]

		local yieldTime = currentTime - timeStarted

		if yieldTime < timeoutDuration then
			return
		end

		threadsTimeStarted[thread] = nil
		threadsTimeoutDuration[thread] = nil

		task.spawn(thread)
	end
end

if YIELD_TIMEOUT then
	RunService.Heartbeat:Connect(updateYieldingThreads)
end

return function<T...>(): Signal<T...>
	local callbacks: { Callback<T...> } = {}
	local currentCallbackIndex = 0

	local function fire(...)
		for _, callback in callbacks do
			local thread = recycleWorkerThread()
			task.spawn(thread, callback, thread, ...)
		end
	end

	local function on(callback: Callback<T...>): Disconnect
		currentCallbackIndex += 1

		local callbackIndex = currentCallbackIndex
		callbacks[callbackIndex] = callback

		return function()
			callbacks[callbackIndex] = nil
		end
	end

	local function once(callback: Callback<T...>): Disconnect
		local disconnect: Disconnect

		disconnect = on(function(...: any)
			disconnect()
			callback(...)
		end)

		return disconnect
	end

	local function wait(timeoutDuration: number?): T...
		local currentThread = coroutine.running()

		once(function(...: T...)
			threadsTimeStarted[currentThread] = nil
			threadsTimeoutDuration[currentThread] = nil

			task.spawn(currentThread, ...)
		end)

		if timeoutDuration then
			assert(YIELD_TIMEOUT, "Enable YIELD_TIMEOUT")

			threadsTimeStarted[currentThread] = os.clock()
			threadsTimeoutDuration[currentThread] = timeoutDuration
		end

		return coroutine.yield()
	end

	local function disconnectAll()
		callbacks = {}
	end

	return {
		Fire = fire,
		On = on,
		Once = once,
		Wait = wait,
		DisconnectAll = disconnectAll,
	}
end
