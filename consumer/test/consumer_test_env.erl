-module(consumer_test_env).
-export([database_url/0]).

database_url() -> env("GRIND_CONSUMER_DATABASE_URL").

env(Name) ->
    case os:getenv(Name) of
        false -> {error, nil};
        Url -> {ok, unicode:characters_to_binary(Url)}
    end.
