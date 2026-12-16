
# local imports
from auth import ConfigData, login
from lock import create_lock_file, release_lock_file

# type imports
from pathlib import Path
from typing import Iterator
from oaipmh_scythe.models import OAIItem

# inbuilt imports
import time
import os
from urllib.parse import urlparse
import logging
from itertools import islice
from datetime import datetime, date
import logging
import sys
from collections import defaultdict
import shutil
from functools import partial

# library imports
from lxml import etree
from oaipmh_scythe import Scythe, IdDoesNotExist
import httpx
import pyrfc6266
from upath import UPath

#tomllib is inbuilt >=3.11. Use tomlli as fallback
try:
    import tomllib
except ImportError:
    try:
        import tomlli as tomllib
    except:
        log.err("toml library not found. "
            "")
        raise SystemExit(1)

#setup logging
#logging.basicConfig(level = logging.INFO)
#logging.getLogger().setLevel(logging.INFO)
logger = None
log = None
identifiers_being_updated = set()
request_client = None

def stringify_xpath_result(x) -> str | list[str]:
    if isinstance(x, list):
        return [stringify_xpath_result(i) for i in x]
    if isinstance(x, tuple):
        return tuple(stringify_xpath_result(i) for i in x)
    if isinstance(x, str):
        return x 
    if isinstance(x, etree._Element):
        return "".join(x.itertext())
        
    return None

def is_valid_url(url:str):
    """
    checks if url provided is valid url 
    code snippet from https://stackoverflow.com/a/38020041
    """
    try:
        res = urlparse(url)
        return all([res.scheme, res.netloc])
    except Exception as e:
        log.debug(f"{url} is not a url")
        return False

def preprocess_config(config:dict):
    """
    preprocess options provided in toml. Following operations
    are done on each of the options

    - storage_directory: path provided converted to absolute path
    """
    storage_dir = config.get("storage_directory")   
    if storage_dir is None:
        # use oaipmh-storage as default directory. 
        logger.warning("No storage_directory found, using folder oaipmh-storage...")
        storage_dir = "oaipmh-storage"
        # Create folder for default behavior if one does not exist
        os.makedirs(storage_dir, exist_ok=True) 
            
    abspath = os.path.abspath(storage_dir)
    if abspath != storage_dir:
        log.warning(f"path {storage_dir} "
                f"is ambiguous. Using path {abspath}")
    config["storage_directory"] = abspath
    if not os.path.exists(abspath):
        raise Exception(f"{abspath} folder does not exist. Create folder and re run script...")
        
def setup_logger(log_level = None):
    if log_level is None:
        log_level = "WARNING"
    logging.basicConfig(level=log_level)
    global logger, log # mostly for annotation purposes
    logger = logging.getLogger(__name__)
    log = logger

def load_config(conf_location : str | Path = "config.txt") -> dict:
    """
    read toml conf_location and output dict containing config
    options.

    Note: namespaces is a table in config toml and gets translated
        as a dictionary which is desired behavior
    """
    defaults = {"mode": "harvest", "log_level": "WARNING"}
    required = {"base_url", "metadata_format", "fetch_xpath"}

    with open(conf_location, "rb") as conf_file:
        conf = tomllib.load(conf_file)
        setup_logger(conf.get("log_level"))
        used_defaults = {(k,v) for k, v in defaults.items()
            if k not in conf}

        last_run = load_last_run(state_location = "state.txt")
        today = datetime.now()
        #last_run, today = None, None
        #if conf.get("fetch_all") == 1:
        if conf.get("mode") is None or conf["mode"] == "harvest":
            conf["_from"] = last_run
            conf["_until"] = conf.get("until", today)
        elif conf.get("mode") == "fetch":
            conf["_from"] = conf.get("from", None)
            conf["_until"] = conf.get("until", None)
        
        if isinstance(conf["_from"], str):
            conf["_from"] = datetime.fromisoformat(conf["_from"])
        
        if isinstance(conf["_until"], str):
            conf["_until"] = datetime.fromisoformat(conf["_until"])
        #print(last_run)
        #raise SystemExit(1)
        if not all(x in conf for x in required):
            raise Exception(f"Missing parameters: {required - set(conf.keys())}")
        
        full_conf = defaults | conf

        logging.info(f"conf provided: {conf}")
        logging.info(f"Using defaults: {used_defaults}")
        return full_conf

def load_last_run(state_location : Path | str = "state.txt") -> str | datetime | None:
    """
    load date stored on filesystem on which date script
    was last executed, and the current date today
    """
    try:
        with open(state_location, "r") as stateFile:
            last_run_str = stateFile.read().strip()
            last_run_date = datetime.fromisoformat(last_run_str)
            #last_run_date = datetime.strptime(last_run_str, 
            #        "%Y-%m-%d").date()
            return last_run_date
            
    except (FileNotFoundError, ValueError):
        log.warning("State file not found or invalid format. " 
            "Defaulting to fetching from earliest record.")
        return None
    

def update_last_run(state_location : Path | str = "state.txt", value: datetime = None):
    """
    update date stored on filesystem on which date script
    was last executed with the current date today
    """
    if value is None or not isinstance(value, datetime):
        logger.warning("Invalid Update date provided, skipping update...")
    with open(state_location, 'w') as f:
        f.write(value.isoformat())
    #logging.warn("Not updating for debug")
    pass


        
def sleep_function(request, delay=0):
    time.sleep(delay)

def add_throttling_scythe(client: Scythe, delay_fn):
    httpx_client = client.client     
    httpx_client.event_hooks["request"].append(delay_fn)

def remove_throttling_scythe(client: Scythe, delay_fn):
    httpx_client = client.client
    hooks = httpx_client.event_hooks["request"]
    try: 
        hook_index = hooks.index(delay_fn)
        del hooks[hook_index]
        logger.info("Delay successfully removed!")
    except ValueError:
        logger.warning("Delay still activated")
        return 
    #httpx_client.event_hooks["request"]

def authenticate_scythe(client: Scythe, config:dict) -> Scythe:
    """
    Add auth information to underlying httpx client in 
    scythe client. Multiple auth types can be provided in 
    config["login_types"] at the same time as a list
    Auth types supported

    basic -> basic http username:password
    cookie -> a login form is submitted to a user provided website,
        and response is set as header
    """ 
    basic_auth_var = None
    login_headers = None
    if "basic" in config["login_types"]:
        basic_auth_var = httpx.BasicAuth(
                                    config["basic"]["username"], 
                                    config["basic"]["password"])
        client.client.auth = basic_auth_var
    for login_type in config["login_types"]:
        if login_type == "basic":
            continue
            
        if login_type == "cookie":
            auth_conf = ConfigData(
                login_uri = config["login_uri"],
                login_uname_el = config["cookie"]["username_xpath"],
                login_passwd_el = config["cookie"]["password_xpath"],
                login_form_el = config["cookie"]["form_xpath"],
                gather_header = "Set-Cookie",
                send_header = "Cookie"
            )
            login_headers = login(auth_conf, config["cookie"]["username"],
                                        config["cookie"]["password"], 
                                        basic_auth = basic_auth_var,
                                        error_file_path = config.get("http_error_output"))
            logging.info(login_headers)
            client.client.headers.update(login_headers)
    global request_client
    if request_client is None:
        request_client = httpx.Client()
        request_client.auth = client.client.auth # for basic auth
        if login_headers is not None:
            request_client.headers.update(login_headers)

    return client

def fetch_metadata_records(scythe_client:Scythe, metadata_format:str,
    config:dict, set_ = None) -> Iterator[OAIItem]:
    """
    perform ListRecords OAI verb from last run to today, 
    and grab first config["limit_entries"] results 
    """
    logger.info(f"{config['_from']}")
    
    records = scythe_client.list_records(
        metadata_prefix = metadata_format,
        from_ = config["_from"], until = config["_until"], set_ = set_) 
    
    # consume iterator skip_count times
    #[None for _ in islice(records, config["skip_count"]) if False] 
    if config.get("limit_entries") is not None or config["limit_entries"] == 0:
        records = islice(records, config["limit_entries"])
    return records
  

def get_record_header_info(basepath:Path | str, record: OAIItem) -> (Path | str, str):
    """
    extract identifier from record header and the corresponding
    path where record would be stored in filesystem
    """
    identifier = record.header.identifier  
    record_path = os.path.join(basepath, identifier) + ".pax"
    return record_path, identifier



def save_metadata_record(record:OAIItem, metadata_format:str, config: dict):
    """
    Save <metadata_format> metadata file which is associated 
    with record, onto disk. Out of date files are removed, 
    if they existed
    """
    pathjoin = os.path.join
    record_path, identifier = get_record_header_info(
            config["storage_directory"], record
        )
    metadata_file_path = pathjoin(record_path, 
            f"{identifier}.{metadata_format}")  
    
    with open(metadata_file_path, 'w', 
            encoding='utf-8') as f:
        log.info(f"writing file: {metadata_file_path}")
        tmp_tree = etree.fromstring(str(record))
        tmp_tree = tmp_tree.find("ns:metadata", namespaces={'ns': 'http://www.openarchives.org/OAI/2.0/'})
        if tmp_tree is not None and len(tmp_tree) > 0:
            tmp_tree = tmp_tree[0] # first child
            f.write(etree.tostring(tmp_tree).decode())  # Save as string for now
        else:
            logger.warning("No metadata record in OAI-PMH response, skipping....") 


def extract_file_uris(record_xml: str | bytes, xpath_expr:str, ns_dict:str) -> list[str]:
    """
    record_xml: metadata xml file present in OAI-PMH
    xpath_expr: user provided xpath that extracts URIs where
        files to be preserved are avavilable
    ns_dict: namespace aliases used in xpath_expr

    returns: list of results of xpath_expr applied on record_xml which are valid
        uris
    """
    tree = etree.XML(str(record_xml))
    logger.debug(ns_dict)
    logger.debug(xpath_expr)
    logger.debug(record_xml)
    vals = tree.xpath(xpath_expr, namespaces=ns_dict)
    #logger.debug(vals)
    #logger.debug([is_valid_url(x) for x in vals])
    for val in vals:
        logger.debug(f"{val} is valid: {is_valid_url(val)}")
    urls = stringify_xpath_result(vals)
    if not isinstance(urls, list):
        urls = [urls]
    return list(filter(is_valid_url, urls))  

def get_default_http_client():
    # return an authenticated httpx client
    if request_client is not None:
        return request_client
    return httpx.Client() # placeholder: replace with authenticated client
        

def _retry_for_too_many_requests(client, url, retry_time = 1):
    # sleep first
    response_code = 429
    response = None
    while response_code == 429:
        time.sleep(retry_time)
        response = client.get(url)
        response_code = response.status_code     
    return response


def extract_filename(response):
    # prefer content-disposation if present, ortherwise use basename of original url
    headers = response.headers
    
    hd = headers["Content-Disposition"]
    logger.info(f"Content-Disposition value: {hd}")
    if hd is not None:
        filename = pyrfc6266.parse_filename(hd)
        logger.info(filename)
        return filename
    
    filename = os.path.basename(str(response.url))
    return filename

def get_web_resource(uri, continue_on_error = False, error_file_path = "error.html") -> (str, str):
    client  = get_default_http_client()
    ret_text = None
    ret_filename = None
    try:
        response = client.get(uri)
        if response.status_code == 429:
            response = _retry_for_too_many_requests(client, uri)
        if response.status_code == 403:
            logger.error(f"cloudflare CF-RAY {response.headers.get('cf-ray')}")
            logger.error(f"Encountered 403: Forbidden for {uri}. Try checking auth section"
                         " of config to ensure it works correctly")
        if response.status_code > 300:
            logger.info(response.headers)
            with open(error_file_path, 'w') as f:
                logger.info(f"writing error file to disc @ {error_file_path}")
                f.write(response.text)
        response.raise_for_status()
        ret_text = response.text
        ret_filename = extract_filename(response)
    # let it fail if fetch fails
    except Exception as e:
        ret_text = None
        ret_filename = None
        if not continue_on_error:
            logger.error(f"Fetching {uri} failed due to {e}. This is fatal."
                     "Stopping....")
            raise e
        else:
            logger.error(f"Fetching {uri} failed due to {e}. Not writing resource to disk.")
    return ret_text, ret_filename 

def save_representation_file(record:OAIItem, metadata_format:str, config:dict):
    """
    Extract URIs from metadata file in record, fetch files,
    and save results on disk
    """
    record_path, _ = get_record_header_info(config["storage_directory"], record)
    files_folder = os.path.join(record_path,
                                "Representation_Preservation")
    if not os.path.exists(files_folder):
        os.makedirs(files_folder, exist_ok = True)
    file_uris = extract_file_uris(record, config["fetch_xpath"],
                                  config["fetch_namespaces"])
    if len(file_uris) == 0:
        logger.warning(f"Applying {config['fetch_xpath']} returned 0 valid URL values")
        shutil.rmtree(record_path)
        return False
    
    for uri in file_uris:
        logger.info(f"getting uri {uri}")
        uri_type = urlparse(uri).scheme
        text, file_name = None, None
        if uri_type in ('http', 'https'):
            text, file_name = get_web_resource(uri, continue_on_error = True)
            if text is None:
                continue
        else:
            file_name = os.path.basename(uri)
            uri_path = UPath(uri, storage_options = config["upath-opts"][uri_type])
            if not uri_path.exists():
                logger.info("skipping {uri} due to upath failing to confirm it's existence")
                continue
            text = uri_path.read_text()
        file_path = os.path.join(files_folder, file_name)
        i = 1
        tmp_path = file_path
        while os.path.exists(tmp_path):
            base, ext = os.path.splitext(tmp_path)
            tmp_path = base + f"-{i}" + ext
            i += 1
        file_path = tmp_path
        with open(file_path, "w") as f:
            logger.info(f"saving {uri} @ {file_path}")
            f.write(text)
    return True
        

def client_set_timeout(client: httpx.Client, timeout_params: dict | None):
    if timeout_params is None:
        logger.info(f"Timeout parameter not provided. Current timeout is {client.timeout}")
        return
    timeout_params_specified = timeout_params.keys() & {"connect", "read", "write", "pool"}
    timeout_params_filtered = dict((k, timeout_params[k]) for k in timeout_params_specified)
    if "default" in timeout_params:
        client.timeout = httpx.Timeout(timeout_params["default"], **timeout_params_filtered)
    else:
        client.timeout = httpx.Timeout(**timeout_params_filtered)
    logger.info(f"Using timeout {client.timeout}")
    # write param skipped as no POST requests sent using

def get_last_fetch_time(identifier, storage_dir):
    record_path = os.path.join(storage_dir, identifier + ".pax")
    fetch_time_path = os.path.join(record_path, ".OAI_DATESTAMP")
    if not os.path.exists(fetch_time_path):
        return None
    with open(fetch_time_path) as f:
        return datetime.fromisoformat(f.read().strip())

def set_last_fetch_time(identifier, datestamp, storage_dir):
    record_path = os.path.join(storage_dir, identifier + ".pax")
    fetch_time_path = os.path.join(record_path, ".OAI_DATESTAMP")
    with open(fetch_time_path, 'w') as f:
        f.write(datestamp.isoformat())
def get_identifiers(scythe, set_, config):
    """
    Do a "GetIdentifiers" request using using config parameters,
    (as well as parameters derived from config). 

    Parameters:
    scythe: Scythe object
    set_: Optional "set=" query parameter to constrain identifiers by OAI-PMH set
    config:  
    """
    identifiers = list()
    # OAI-DC is guaranteed to give exhaustive list of formats that match requirement
    
    mprefix = "oai_dc"
    logger.info(f'fetching {config["_from"]}...{config["_until"]}')
    identifier_fetch = scythe.list_identifiers(
                metadata_prefix = mprefix,
                from_ = config["_from"],   
                until=config["_until"], set_ = set_)
    if config.get("limit_identifiers") is not None and config.get("limit_identifiers") != 0:
        identifier_fetch = islice(identifier_fetch, config["limit_identifiers"])
    
    for header in identifier_fetch:
        datestamp = datetime.fromisoformat(header.datestamp)
        identifiers.append((datestamp, header.identifier))
    ret_list = identifiers
    logger.info(f"Identifers found: {len(ret_list)}")
    return ret_list

def clear_existing_identifier(identifier, config):
    path = os.path.join(config["storage_directory"], identifier + ".pax")
    if os.path.exists(path):
        shutil.rmtree(path) 
        # some small chance of data loss, if fail happens in fetch of identifier documents
        # rmtree could be replaced with moving to a tmp folder which then gets removed on success
    os.makedirs(path, exist_ok=True)

def repeat_if_failed(callable, timeout, skip_error = None):
    # code has to be repeated because no valid default value 
    class DummyException(Exception):
        pass

    if skip_error is None:
        skip_error = DummyException    
    while True:
        try:
            return callable()
        except skip_error:
            return skip_error # DummyException never raised and so never returned
        except Exception as e:
            logger.warning(f"Encountered {e}")
            logger.warning(f"Waiting for {timeout} seconds")
            time.sleep(timeout)
            timeout *= 1.5

def main():
    config = load_config("config.toml")
    preprocess_config(config)
    lockfile_path = os.path.join(config["storage_directory"], ".modify_lock")
    if not create_lock_file(lockfile_path):
        logging.error("Lock File found, another program is currently modifying the directories...")
        return
    last_fetched_record = None
    try:
        with Scythe(config["base_url"]) as scythe:
            delay_function = None
            # add read timeout to scythe client
            client_set_timeout(scythe.client, config.get("httpx_timeout"))
            if config.get("auth") is not None:
                authenticate_scythe(scythe, config["auth"])

            if config.get("delay_identifier_fetch") is not None:
                delay_function = partial(sleep_function, delay = config.get("delay_identifier_fetch"))

            set_list = [None]
            entries_fetched = 0

            if config.get("sets") is not None and len(config.get("sets")) > 0:
                set_list = config.get("sets")
            
            client_set_timeout(get_default_http_client(), config.get("httpx_timeout")) 
            for set_ in set_list:
                # list identifiers
                if delay_function is not None:
                    add_throttling_scythe(scythe, delay_function)
                identifiers = get_identifiers(scythe, set_, config)
                if delay_function is not None:
                    remove_throttling_scythe(scythe, delay_function)
                
                formats = list(scythe.list_metadata_formats())
                
                for datestamp, identifier in identifiers:
                    logger.warning(f"Entry number {entries_fetched}")
                    if config.get("limit_entries") is not None and entries_fetched >= config.get("limit_entries"):
                        break
                    previously_fetched_timestamp = get_last_fetch_time(identifier, config["storage_directory"])
                    if previously_fetched_timestamp is not None and datestamp <= previously_fetched_timestamp:
                        logger.info(f"Identifier {identifier} has been previously fetched. Skipping.")
                        continue # cached value is valid and need not be modified
                    clear_existing_identifier(identifier, config)
                    #formats = repeat_if_failed(partial(scythe.list_metadata_formats, identifier), 1)
                    record = repeat_if_failed(partial(scythe.get_record, identifier, config["metadata_format"]), 1, IdDoesNotExist)
                    if not save_representation_file(record, config["metadata_format"], config):
                        logger.warning("Representation file could not be saved... skipping...")
                        continue # skip to next identifier
                    
                    save_metadata_record(record, config["metadata_format"], config)
                    for mformat in formats:
                        mprefix = mformat.metadataPrefix
                        if mprefix == config["metadata_format"]:
                            continue
                        
                        record = repeat_if_failed(partial(scythe.get_record, identifier, mprefix), 1, IdDoesNotExist)
                        if isinstance(record, Exception):
                            logger.warning(f"Skipping metadata format {mformat} for {identifier} due to {record}")
                            continue

                        save_metadata_record(record, mprefix, config)
                    
                    set_last_fetch_time(identifier, datestamp, config["storage_directory"])
                    last_fetched_record = record
                    entries_fetched += 1
                        
                            
        if config["mode"] == "harvest":
            if config.get("limit_entries") is not None:
                logger.warning("Limit entries used in conjunction with harvest. This can create a partially fetched state. Not updating state.txt....")
                last_timestamp = last_fetched_record.header.datestamp
                logger.warning(f"Last record fetched timestamp: {last_timestamp}.")
                logger.warning("OAI-PMH feeds do not guarantee chronological order of fetch. So fetching until this timestamp may or may not yield a similar fetch")
            else:
                update_last_run(value = config["_until"])
    finally:
        release_lock_file(lockfile_path)




if __name__ == '__main__':
    main()
