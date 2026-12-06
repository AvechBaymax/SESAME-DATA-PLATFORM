"""api/config.py: the Supabase settings the data dashboard reads with."""
from api.config import dashboard_config


def test_config_from_environment():
    status, payload = dashboard_config({"SUPABASE_URL": " https://x.supabase.co ", "SUPABASE_ANON_KEY": "anon"})
    assert status == 200
    assert payload == {"supabaseUrl": "https://x.supabase.co", "supabaseAnonKey": "anon"}


def test_missing_settings_return_503():
    assert dashboard_config({"SUPABASE_URL": "https://x.supabase.co"})[0] == 503
    assert dashboard_config({})[0] == 503
