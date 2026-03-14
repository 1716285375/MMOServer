-- 伪代码脚本：匹配成功时原子移除队列并创建房间
-- 实际生产环境可用 EVAL 执行，避免多次 Redis 往返带来的竞态。

local pool_key = KEYS[1]
local room_key = KEYS[2]
local room_id = ARGV[1]
local player_list = ARGV[2]
local mode = ARGV[3]
local create_time = ARGV[4]

for uid in string.gmatch(player_list, '([^,]+)') do
    redis.call('ZREM', pool_key, uid)
end

redis.call('HSET', room_key,
    'room_id', room_id,
    'players', player_list,
    'mode', mode,
    'status', 'waiting',
    'create_time', create_time)
redis.call('EXPIRE', room_key, 1800)

return 1
