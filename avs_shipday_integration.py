"""
AVS-Shipday Integration Module
Handles bidirectional integration between Address Verification Service and Shipday API
"""

import requests
import json
import re
import base64
import time
from datetime import datetime
from typing import Dict, List, Optional
from enum import Enum
import logging
import order_cache

logger = logging.getLogger(__name__)


class VerificationStatus(Enum):
    """AVS Verification Status Enum"""
    PENDING = 1
    SUCCESS = 2
    FAILED = 3
    RETURNED = 4


class MediaType(Enum):
    """AVS Media Type Enum"""
    IMAGE = 1
    VIDEO = 2


class AVSShipdayIntegration:
    """Main integration class for AVS and Shipday"""

    def __init__(self,
                 shipday_api_key: str,
                 avs_vendor_id: str,
                 avs_subscription_key: str,
                 avs_base_url: str = "https://alat-dev-apim.azure-api.net/customops"):
        """
        Initialize the integration

        Args:
            shipday_api_key: Your Shipday API key
            avs_vendor_id: Your vendor ID provided by AVS (GUID)
            avs_subscription_key: Subscription key for AVS API
            avs_base_url: AVS API base URL (default is development)
        """
        self.shipday_api_key = shipday_api_key
        self.avs_vendor_id = avs_vendor_id
        self.avs_subscription_key = avs_subscription_key
        self.avs_base_url = avs_base_url

        self.shipday_base_url = "https://api.shipday.com"

    # ==================== PHASE 1: RECEIVE FROM AVS ====================

    def handle_avs_request(self, request_data: Dict) -> Dict:
        """
        Handle incoming address verification request from AVS
        Creates corresponding tasks in Shipday

        Supports two payload formats:
        1. Legacy format: { vendorId, addressVerificationResponses: [...] }
        2. New AVS format: { customer_reference, subject_first_name, address_street, ... }

        Args:
            request_data: The JSON payload from AVS

        Returns:
            Response dictionary with status and request ID
        """
        try:
            # Detect payload format
            if 'customer_reference' in request_data:
                # New AVS format - single verification request
                # Record exactly what AVS sends in subject_phone (repr shows missing/empty/whitespace)
                logger.info(
                    f"AVS_REQUEST customer_reference={request_data.get('customer_reference')} "
                    f"subject_phone={request_data.get('subject_phone', '<missing>')!r}"
                )
                # Keep the raw body (last 20) for GET /api/v1/admin/recent-avs-requests
                order_cache.store_raw_request(request_data.get('customer_reference'),
                                              json.dumps(request_data))
                verification_request = self._normalize_avs_payload(request_data)
                verification_requests = [verification_request]
                activity_id = verification_request.get('activityId')
            elif 'vendorId' in request_data:
                # Legacy format
                vendor_id = request_data.get('vendorId')
                verification_requests = request_data.get('addressVerificationResponses', [])

                if not vendor_id or not verification_requests:
                    return {
                        "status": "error",
                        "message": "Invalid request: missing vendorId or verification requests",
                        "requestId": None
                    }
                activity_id = verification_requests[0].get('activityId') if verification_requests else None
            else:
                return {
                    "status": "error",
                    "message": "Invalid request format: missing customer_reference or vendorId",
                    "requestId": None
                }

            # Process each verification request
            created_tasks = []
            for request in verification_requests:
                req_activity_id = request.get('activityId')

                # Create Shipday delivery task
                shipday_order = self._create_shipday_order(request)

                if shipday_order:
                    created_tasks.append({
                        'activityId': req_activity_id,
                        'shipdayOrderId': shipday_order.get('orderId')
                    })
                    if req_activity_id:
                        order_cache.record_single_activity(
                            req_activity_id, request.get('cif', ''), request.get('customerName', ''),
                            request.get('address', ''), shipday_order.get('orderId'))

            # Return success response
            if created_tasks:
                return {
                    "status": "success",
                    "message": "AVR request has been submitted successfully. Please track status using the request ID provided.",
                    "requestId": activity_id,
                    "createdTasks": created_tasks
                }
            else:
                return {
                    "status": "error",
                    "message": "Failed to create Shipday orders",
                    "requestId": None
                }

        except Exception as e:
            return {
                "status": "error",
                "message": f"Error processing request: {str(e)}",
                "requestId": None
            }

    @staticmethod
    def _payload_for_log(avs_response: Dict) -> str:
        """The result sent to AVS as JSON, with media bytes removed (kept for the status endpoint)."""
        try:
            slim = dict(avs_response)
            slim['addressMedia'] = [{k: v for k, v in (m or {}).items() if k != 'contentBase64'}
                                    for m in (avs_response.get('addressMedia') or [])]
            return json.dumps(slim)
        except Exception:
            return None

    @staticmethod
    def bulk_record_to_request(record: Dict) -> Dict:
        """Map one record of an AVS bulk batch (spec Part 3.3) to our internal verification request."""
        profile = record.get('profileData') or {}

        def text(source, key):
            value = source.get(key)
            return str(value).strip() if value is not None else ''

        name = ' '.join(part for part in (text(profile, 'firstname'), text(profile, 'middlename'),
                                          text(profile, 'lastname')) if part)
        address = text(record, 'fullAddress') or ', '.join(part for part in (
            text(record, k) for k in ('street', 'town', 'lcda', 'lga', 'city', 'state', 'country')) if part)
        landmark = text(record, 'landmark')
        notes = [part for part in (text(record, 'additionalInformation'),
                                   f"Landmark: {landmark}" if landmark else '') if part]
        phone_raw = text(profile, 'phoneNumber')
        return {
            'activityId': text(record, 'activityId'),
            'customerName': name or 'Unknown Customer',
            'address': address,
            'customerPhoneNumber': AVSShipdayIntegration._extract_phone(phone_raw)
            or AVSShipdayIntegration.PLACEHOLDER_PHONE,
            'cif': text(profile, 'cif'),
            'additionalInformation': ' | '.join(notes),
        }

    def create_bulk_shipday_order(self, record: Dict) -> Optional[Dict]:
        """Create the Shipday order for one bulk record; the Shipday response, or None on failure."""
        return self._create_shipday_order(self.bulk_record_to_request(record))

    def _normalize_avs_payload(self, avs_data: Dict) -> Dict:
        """
        Normalize new AVS payload format to internal format

        Args:
            avs_data: New AVS format payload

        Returns:
            Normalized verification request
        """
        # AVS field names vary in case (e.g. "Subject_phone" vs "subject_phone"),
        # so look everything up case-insensitively.
        fields = {str(k).lower(): v for k, v in avs_data.items()}

        def field(*names) -> str:
            for name in names:
                value = fields.get(name.lower())
                if value is not None and str(value).strip():
                    return str(value).strip()
            return ''

        # Build customer name from subject fields
        name_parts = [field('subject_first_name'), field('subject_middle_name'), field('subject_last_name')]
        customer_name = ' '.join(part for part in name_parts if part).strip()

        # Build full address — use fullAddress directly if provided, else build from parts
        full_address = field('fullAddress', 'full_address')
        if not full_address:
            address_parts = [field(name) for name in (
                'address_street', 'address_landmark', 'address_lga', 'address_city',
                'address_state', 'address_postal_code', 'address_country')]
            address_parts = [part for part in address_parts if part]
            full_address = ', '.join(address_parts) if address_parts else 'Address not provided'

        subject_phone = field('subject_phone')
        # Notes for the driver; drop the leading " - " AVS sends when there are no notes
        additional_info = field('additional_information', 'additionalInformation').lstrip(' -').strip()

        # The customer's CIF (e.g. "R014627256") is shown to the driver. AVS originally sent
        # it in subject_phone; also accept a dedicated field if they add one.
        cif = field('subject_cif', 'cif', 'customer_cif')
        if not cif and self._looks_like_cif(subject_phone):
            cif = subject_phone

        # subject_phone now carries the real phone number; fall back to the number at the
        # end of additional_information ("<notes> - <phone number>")
        phone = (self._extract_phone(subject_phone) or self._extract_phone(additional_info)
                 or self.PLACEHOLDER_PHONE)

        return {
            'activityId': field('customer_reference'),
            'customerName': customer_name or 'Unknown Customer',
            'address': full_address,
            'customerPhoneNumber': phone,
            'cif': cif,
            'visitDate': datetime.utcnow().isoformat() + 'Z',
            'additionalComments': field('verification_type') or 'AddressVerification',
            'additionalInformation': additional_info,
            # Preserve original data for reference
            'originalPayload': avs_data
        }

    @staticmethod
    def _looks_like_cif(value: str) -> bool:
        """AVS customer CIFs look like "R014627256" (R followed by digits)."""
        return bool(value) and re.fullmatch(r'[Rr]\d{6,}', value.strip()) is not None

    # Used when AVS provides no usable phone number (Shipday requires one)
    PLACEHOLDER_PHONE = '08000000000'

    @staticmethod
    def _extract_phone(text: str) -> str:
        """Return the last phone-number-like value in text (10-14 digits, optional +,
        spaces/dashes/brackets allowed inside, e.g. "+234(810)9610365"), or '' if none.
        CIFs like R014627256 don't match."""
        if not text:
            return ''
        # AVS separates notes from the phone number with " - "; check the last segment first
        for segment in reversed(re.split(r'\s+-\s+', text)):
            matches = re.findall(r'(?<![\w])\+?\(?\d[\d\s()-]{8,20}\d(?![\w])', segment)
            for candidate in reversed(matches):
                digits = re.sub(r'[\s()-]', '', candidate)
                if 10 <= len(digits.lstrip('+')) <= 14:
                    return digits
        return ''

    def _create_shipday_order(self, verification_request: Dict) -> Optional[Dict]:
        """
        Create a delivery order in Shipday based on AVS verification request

        Args:
            verification_request: Single verification request from AVS

        Returns:
            Shipday order response or None if failed
        """
        try:
            # Extract address information
            customer_name = verification_request.get('customerName', '')
            address = verification_request.get('address', '')
            activity_id = verification_request.get('activityId', '')
            phone = verification_request.get('customerPhoneNumber') or self.PLACEHOLDER_PHONE
            additional_info = verification_request.get('additionalInformation', '')
            cif = verification_request.get('cif', '')

            # Prepare Shipday order payload - minimal required fields
            shipday_payload = {
                "orderNumber": activity_id,
                "customerName": customer_name,
                "customerAddress": address,
                "customerPhoneNumber": phone,
                "restaurantName": "AVS Verification HQ",
                "restaurantAddress": "Victoria Island, Lagos, Nigeria",
                "restaurantPhoneNumber": "08000000000"
            }

            # Show AVS's additional information (which includes the customer's phone
            # number) and the CIF to the driver as delivery instructions
            instructions = [part for part in (additional_info, f"CIF: {cif}" if cif else '') if part]
            if instructions:
                shipday_payload["deliveryInstruction"] = ' | '.join(instructions)

            # Make API call to Shipday
            headers = {
                "Authorization": f"Basic {self.shipday_api_key}",
                "Content-Type": "application/json"
            }

            shipday_url = f"{self.shipday_base_url}/orders"
            print(f"[Shipday] Creating order at: {shipday_url}")
            print(f"[Shipday] Payload: {json.dumps(shipday_payload)[:500]}")

            response = requests.post(
                shipday_url,
                headers=headers,
                json=shipday_payload,
                timeout=60
            )

            print(f"[Shipday] Response Status: {response.status_code}")
            print(f"[Shipday] Response Body: {response.text[:500] if response.text else 'empty'}")

            if response.status_code in [200, 201]:
                try:
                    result = response.json()
                    # Check if Shipday reported success
                    if result.get('success') == True:
                        # Cache order_id → activityId so ORDER_DELETE can look it up later
                        shipday_order_id = result.get('orderId')
                        if shipday_order_id and activity_id:
                            order_cache.store(str(shipday_order_id), activity_id)
                        return result
                    else:
                        print(f"[Shipday] API returned success=false: {result}")
                        return None
                except Exception as json_err:
                    print(f"[Shipday] Failed to parse JSON: {json_err}, raw: {response.text[:200]}")
                    return None
            else:
                print(f"Error creating Shipday order: {response.status_code} - {response.text}")
                return None

        except Exception as e:
            print(f"Exception creating Shipday order: {str(e)}")
            return None

    # ==================== PHASE 2: SEND TO AVS ====================

    # Waits between attempts when AVS answers 5xx/429 or the call fails outright
    AVS_RETRY_DELAYS = (30, 120, 300)
    # (connect, read) seconds; AVS has taken ~5 minutes to answer under load
    AVS_TIMEOUT = (15, 300)

    def submit_verification_result(self,
                                   activity_id: str,
                                   shipday_order_data: Dict,
                                   verification_details: Dict,
                                   max_attempts: int = 1) -> Dict:
        """
        Submit completed verification result back to AVS

        Args:
            activity_id: The original activityId from AVS
            shipday_order_data: Completed order data from Shipday
            verification_details: Additional verification details collected
            max_attempts: Total tries when AVS returns 5xx/429 or the request
                fails (timeout, connection error). Other errors are not retried.
                Every attempt is written to the submission log.

        Returns:
            Response from the last AVS attempt
        """
        result = {}
        for attempt in range(1, max(1, max_attempts) + 1):
            result = self._submit_verification_once(activity_id, shipday_order_data, verification_details)
            code = result.get("status_code")
            retryable = result.get("exception") or code == 429 or (code or 0) >= 500
            if result.get("success") or not retryable or attempt >= max_attempts:
                break
            delay = self.AVS_RETRY_DELAYS[min(attempt, len(self.AVS_RETRY_DELAYS)) - 1]
            print(f"[AVS] Attempt {attempt}/{max_attempts} for {activity_id} got {code}; retrying in {delay}s")
            time.sleep(delay)
        result["attempts"] = attempt
        return result

    def _submit_verification_once(self,
                                  activity_id: str,
                                  shipday_order_data: Dict,
                                  verification_details: Dict) -> Dict:
        """One POST to AVS, logged to the submission log."""
        try:
            # Construct AVS response payload
            avs_response = self._build_avs_response(activity_id, shipday_order_data, verification_details)

            avs_payload = {
                "vendorId": self.avs_vendor_id,
                "addressVerificationResponses": [avs_response]
            }

            # Prepare headers
            headers = {
                "Content-Type": "application/json",
                "x-vendor-id": self.avs_vendor_id,
                "Ocp-Apim-Subscription-Key": self.avs_subscription_key
            }

            # Build full URL
            full_url = f"{self.avs_base_url}/api/AddressVendor/receive-verification-response"

            print(f"[AVS] Submitting to: {full_url}")
            print(f"[AVS] Vendor ID: {self.avs_vendor_id}")
            print(f"[AVS] Subscription Key (first 8 chars): {self.avs_subscription_key[:8] if self.avs_subscription_key else 'NOT SET'}...")
            print(f"[AVS] Payload: {json.dumps(avs_payload, indent=2)[:1000]}")

            # Submit to AVS
            response = requests.post(
                full_url,
                headers=headers,
                json=avs_payload,
                timeout=self.AVS_TIMEOUT
            )

            print(f"[AVS] Response Status: {response.status_code}")
            print(f"[AVS] Response Body: {response.text[:500] if response.text else 'empty'}")

            order_cache.log_submission(activity_id, avs_response.get('verificationStatus'),
                                       response.status_code == 200, response.status_code, response.text,
                                       self._payload_for_log(avs_response))

            if response.status_code == 200:
                try:
                    response_json = response.json()
                except:
                    response_json = {"raw": response.text}
                return {
                    "success": True,
                    "status_code": 200,
                    "message": "Verification result submitted successfully",
                    "response": response_json
                }
            else:
                return {
                    "success": False,
                    "status_code": response.status_code,
                    "message": "Failed to submit verification result",
                    "error": response.text,
                    "url_called": full_url
                }

        except Exception as e:
            order_cache.log_submission(activity_id, None, False, None, f"Exception: {e}")
            return {
                "success": False,
                "status_code": 500,
                "exception": True,
                "message": f"Exception submitting result: {str(e)}"
            }

    def _build_avs_response(self,
                           activity_id: str,
                           shipday_data: Dict,
                           verification_details: Dict) -> Dict:
        """
        Build AVS response object from Shipday data and verification details

        Args:
            activity_id: Original activity ID
            shipday_data: Data from Shipday
            verification_details: Verification details collected by field agent

        Returns:
            Formatted AVS response object
        """
        # Extract media from verification details
        address_media = []
        if 'photos' in verification_details:
            for photo in verification_details['photos']:
                address_media.append({
                    "fileName": photo.get('fileName', 'photo.jpg'),
                    "contentBase64": photo.get('base64Content', ''),
                    "contentType": photo.get('contentType', 'image/jpeg'),
                    "mediaType": MediaType.IMAGE.value,
                    "latitude": float(photo.get('latitude', 0) or 0),
                    "longitude": float(photo.get('longitude', 0) or 0)
                })

        # AVS requires at least one addressMedia item — add placeholder if none
        if not address_media:
            # 10x10 white PNG as placeholder (AVS rejects 1x1 JPEG as "Invalid media data")
            address_media.append({
                "fileName": "no_photo_available.png",
                "contentBase64": "iVBORw0KGgoAAAANSUhEUgAAAAoAAAAKCAIAAAACUFjqAAAAEElEQVR4nGP4jxcwjEpjAwD6Hirkl4HYkQAAAABJRU5ErkJggg==",
                "contentType": "image/png",
                "mediaType": MediaType.IMAGE.value,
                "latitude": 0.0,
                "longitude": 0.0
            })

        # Build response object with only the 16 required fields
        response = {
            "activityId": activity_id,
            "customerName": verification_details.get('customerName', ''),
            "address": verification_details.get('address', ''),
            "visitDate": verification_details.get('visitDate', datetime.utcnow().isoformat() + 'Z'),
            "addressExists": verification_details.get('addressExists', True),
            "isResidentialAddress": verification_details.get('isResidentialAddress', True),
            "isCustomerResidence": verification_details.get('isCustomerResidence', True),
            "isCustomerKnown": verification_details.get('isCustomerKnown', False),
            "relationshipWithPersonMet": verification_details.get('relationshipWithPersonMet', 'Not specified'),
            "nameOfPersonMet": verification_details.get('nameOfPersonMet', 'Name not given'),
            "easeOfLocation": verification_details.get('easeOfLocation', 'Medium'),
            "comments": verification_details.get('comments', ''),
            "receivedDate": datetime.utcnow().isoformat() + 'Z',
            "verificationStatus": verification_details.get('verificationStatus', VerificationStatus.SUCCESS.value),
            "addressMedia": address_media,
            "reportUrl": verification_details.get('reportUrl') or "https://avs-shipday-production.onrender.com"
        }

        return response

    @staticmethod
    def _parse_name(full_name: str) -> tuple:
        """
        Parse full name into first and last name

        Args:
            full_name: Full name string

        Returns:
            Tuple of (first_name, last_name)
        """
        if not full_name:
            return ("Unknown", "Unknown")

        parts = full_name.strip().split()
        if len(parts) == 0:
            return ("Unknown", "Unknown")
        elif len(parts) == 1:
            return (parts[0], parts[0])
        else:
            # First part is first name, rest is last name
            first_name = parts[0]
            last_name = ' '.join(parts[1:])
            return (first_name, last_name)

    @staticmethod
    def _parse_address(address: str) -> Dict[str, str]:
        """
        Parse address string into components

        Args:
            address: Full address string

        Returns:
            Dictionary with street, city, state, country
        """
        if not address:
            return {
                'street': 'Unknown',
                'city': 'Unknown',
                'state': 'Unknown',
                'country': 'Nigeria'
            }

        # Split address by commas
        parts = [p.strip() for p in address.split(',')]

        # Default values
        result = {
            'street': parts[0] if len(parts) > 0 else 'Unknown',
            'city': 'Unknown',
            'state': 'Unknown',
            'country': 'Nigeria'
        }

        # Try to extract city, state, country
        if len(parts) >= 2:
            result['city'] = parts[1] if parts[1] else 'Unknown'
        if len(parts) >= 3:
            result['state'] = parts[2] if parts[2] else 'Unknown'
        if len(parts) >= 4:
            result['country'] = parts[3] if parts[3] else 'Nigeria'

        # Common patterns for Nigerian addresses
        address_lower = address.lower()

        # Extract city from common patterns
        if 'lagos' in address_lower and result['city'] == 'Unknown':
            result['city'] = 'Lagos'
            result['state'] = 'Lagos'
        elif 'abuja' in address_lower and result['city'] == 'Unknown':
            result['city'] = 'Abuja'
            result['state'] = 'FCT'
        elif 'ikeja' in address_lower and result['city'] == 'Unknown':
            result['city'] = 'Ikeja'
            result['state'] = 'Lagos'
        elif 'port harcourt' in address_lower and result['city'] == 'Unknown':
            result['city'] = 'Port Harcourt'
            result['state'] = 'Rivers'

        # Always default to Nigeria if country not specified
        if 'nigeria' in address_lower or result['country'] == 'Unknown':
            result['country'] = 'Nigeria'

        return result

    # ==================== SHIPDAY API METHODS ====================

    def fetch_shipday_order(self, order_ref: str) -> tuple:
        """
        Get order details from Shipday, keeping the upstream status code.

        Shipday's GET /orders/{x} looks orders up by order number (our AVS
        activityId UUID); numeric Shipday order IDs are not reliably found.

        Args:
            order_ref: Shipday order number

        Returns:
            (status_code, data) — status_code is Shipday's HTTP status
            (0 on network error); data is the parsed body or None
        """
        try:
            headers = {
                "Authorization": f"Basic {self.shipday_api_key}",
                "Content-Type": "application/json"
            }

            response = requests.get(
                f"{self.shipday_base_url}/orders/{order_ref}",
                headers=headers,
                timeout=30
            )

            if response.status_code != 200:
                print(f"Error fetching Shipday order: {response.status_code}")
            try:
                data = response.json()
            except ValueError:
                data = None
            return response.status_code, data

        except Exception as e:
            print(f"Exception fetching Shipday order: {str(e)}")
            return 0, None

    def get_shipday_order(self, order_id: str) -> Optional[Dict]:
        """
        Get order details from Shipday

        Args:
            order_id: Shipday order number

        Returns:
            Order details or None
        """
        status_code, data = self.fetch_shipday_order(order_id)
        return data if status_code == 200 else None

    def query_shipday_orders(self, start_time: str, end_time: str,
                             order_status: str = None,
                             start_cursor: int = 1, end_cursor: int = 100) -> tuple:
        """
        Query Shipday orders by placement time range (POST /orders/query).

        Unlike GET /orders (active orders only, ignores filters), this covers
        delivered/failed orders and respects the date range.

        Args:
            start_time: ISO-8601 UTC start, e.g. 2026-10-26T00:00:00Z
            end_time: ISO-8601 UTC end
            order_status: Optional Shipday status, e.g. ALREADY_DELIVERED
            start_cursor: 1-based index of the first result
            end_cursor: index of the last result

        Returns:
            (status_code, data) — status_code is Shipday's HTTP status
            (0 on network error); data is the parsed body or None
        """
        try:
            headers = {
                "Authorization": f"Basic {self.shipday_api_key}",
                "Content-Type": "application/json"
            }

            body = {
                "startTime": start_time,
                "endTime": end_time,
                "startCursor": start_cursor,
                "endCursor": end_cursor
            }
            if order_status:
                body["orderStatus"] = order_status

            response = requests.post(
                f"{self.shipday_base_url}/orders/query",
                headers=headers,
                json=body,
                timeout=60
            )

            if response.status_code != 200:
                print(f"Error querying orders: {response.status_code} {response.text[:300]}")
            try:
                data = response.json()
            except ValueError:
                data = response.text[:500] or None
            return response.status_code, data

        except Exception as e:
            print(f"Exception querying orders: {str(e)}")
            return 0, None

    # ==================== UTILITY METHODS ====================

    @staticmethod
    def download_image_to_base64(image_url: str) -> tuple:
        """
        Download an image from a URL and convert to base64.

        Args:
            image_url: URL of the image to download

        Returns:
            Tuple of (base64_string, content_type) or ("", "") on failure
        """
        try:
            response = requests.get(image_url, timeout=30)
            if response.status_code == 200:
                base64_content = base64.b64encode(response.content).decode('utf-8')
                content_type = response.headers.get('Content-Type', 'image/jpeg')
                return (base64_content, content_type)
            else:
                print(f"[Image] Failed to download {image_url}: HTTP {response.status_code}")
                return ("", "")
        except Exception as e:
            print(f"[Image] Error downloading {image_url}: {str(e)}")
            return ("", "")

    @staticmethod
    def encode_image_to_base64(image_path: str) -> str:
        """
        Encode image file to base64 string

        Args:
            image_path: Path to image file

        Returns:
            Base64 encoded string
        """
        try:
            with open(image_path, 'rb') as image_file:
                return base64.b64encode(image_file.read()).decode('utf-8')
        except Exception as e:
            print(f"Error encoding image: {str(e)}")
            return ""

    @staticmethod
    def validate_avs_payload(payload: Dict) -> tuple[bool, List[str]]:
        """
        Validate AVS payload against requirements

        Args:
            payload: The payload to validate

        Returns:
            Tuple of (is_valid, list_of_errors)
        """
        errors = []

        # Validate vendorId
        if not payload.get('vendorId'):
            errors.append("vendorId is required")

        # Validate addressVerificationResponses
        responses = payload.get('addressVerificationResponses', [])
        if not responses:
            errors.append("addressVerificationResponses must contain at least one record")

        for idx, response in enumerate(responses):
            prefix = f"Response[{idx}]"

            # Required fields
            required_fields = {
                'activityId': None,
                'customerName': 150,
                'address': 300,
                'visitDate': None,
                'addressExists': None,
                'isResidentialAddress': None,
                'isCustomerResidence': None,
                'isCustomerKnown': None,
                'relationshipWithPersonMet': 50,
                'nameOfPersonMet': 150,
                'easeOfLocation': 100,
                'comments': None,
                'receivedDate': None,
                'verificationStatus': None,
                'addressMedia': None,
                'reportUrl': None
            }

            for field, max_length in required_fields.items():
                if field not in response or response[field] is None:
                    errors.append(f"{prefix}.{field} is required")
                elif max_length and isinstance(response[field], str):
                    if len(response[field]) > max_length:
                        errors.append(f"{prefix}.{field} exceeds max length of {max_length}")

            # Validate addressMedia
            media = response.get('addressMedia', [])
            if not media:
                errors.append(f"{prefix}.addressMedia is required (regulatory requirement)")
            else:
                for media_idx, item in enumerate(media):
                    media_prefix = f"{prefix}.addressMedia[{media_idx}]"
                    if not item.get('fileName'):
                        errors.append(f"{media_prefix}.fileName is required")
                    if not item.get('contentBase64'):
                        errors.append(f"{media_prefix}.contentBase64 is required")
                    if not item.get('contentType'):
                        errors.append(f"{media_prefix}.contentType is required")
                    if not item.get('mediaType'):
                        errors.append(f"{media_prefix}.mediaType is required")

            # Validate reportUrl format
            report_url = response.get('reportUrl', '')
            if report_url and not (report_url.startswith('http://') or report_url.startswith('https://')):
                errors.append(f"{prefix}.reportUrl must be a valid absolute URL")

        return len(errors) == 0, errors
