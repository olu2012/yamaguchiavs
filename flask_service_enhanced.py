"""
Enhanced Flask Service for AVS-Shipday Integration
Provides REST API endpoints for bidirectional AVS and Shipday integration.
"""

import os
import sqlite3
import hashlib
import re
import json
import logging
import hmac
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from functools import wraps
from datetime import datetime, timedelta, timezone
from typing import Optional, Dict, Any

from flask import Flask, request, jsonify
from flask_cors import CORS
from werkzeug.exceptions import HTTPException
from flasgger import Swagger

import order_cache
from avs_shipday_integration import (
    AVSShipdayIntegration,
    VerificationStatus,
    MediaType
)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Initialize Flask app
app = Flask(__name__)
CORS(app, origins=os.getenv("CORS_ORIGINS", "*").split(","))

# Configuration
app.config.update(
    JSON_SORT_KEYS=False,
    MAX_CONTENT_LENGTH=16 * 1024 * 1024  # 16MB max for photo uploads
)

# Swagger configuration
swagger_config = {
    "headers": [],
    "specs": [
        {
            "endpoint": "apispec",
            "route": "/apispec.json",
            "rule_filter": lambda rule: True,
            "model_filter": lambda tag: True,
        }
    ],
    "static_url_path": "/flasgger_static",
    "swagger_ui": True,
    "specs_route": "/docs"
}

swagger_template = {
    "swagger": "2.0",
    "info": {
        "title": "AVS-Shipday Integration API",
        "description": "REST API for bidirectional AVS and Shipday integration. Handles address verification requests from AVS and submits verification results back.",
        "version": "2.0.0",
        "contact": {
            "name": "API Support"
        }
    },
    "securityDefinitions": {
        "ApiKeyAuth": {
            "type": "apiKey",
            "in": "header",
            "name": "X-API-Key",
            "description": "API key for authentication"
        },
        "BearerAuth": {
            "type": "apiKey",
            "in": "header",
            "name": "Authorization",
            "description": "Bearer token (format: Bearer <api_key>)"
        }
    },
    "tags": [
        {"name": "Health", "description": "Health check endpoints"},
        {"name": "AVS Integration", "description": "AVS address verification endpoints"},
        {"name": "Orders", "description": "Shipday order management endpoints"},
        {"name": "Webhooks", "description": "Webhook handlers"}
    ]
}

swagger = Swagger(app, config=swagger_config, template=swagger_template)

# Environment variables
API_KEY = os.getenv("API_KEY")
SHIPDAY_API_KEY = os.getenv("SHIPDAY_API_KEY")
AVS_VENDOR_ID = os.getenv("AVS_VENDOR_ID")
AVS_SUBSCRIPTION_KEY = os.getenv("AVS_SUBSCRIPTION_KEY")
AVS_BASE_URL = os.getenv("AVS_BASE_URL", "https://alat-dev-apim.azure-api.net/customops")
SHIPDAY_WEBHOOK_SECRET = os.getenv("SHIPDAY_WEBHOOK_SECRET")

# Feedback comments sent to AVS with verification results
AVS_SUCCESS_COMMENT = "Address exists and customer resides"
AVS_FAILURE_COMMENT = "Address doesn't exist"


def require_api_key(f):
    """Decorator to require API key authentication."""
    @wraps(f)
    def decorated(*args, **kwargs):
        if not API_KEY:
            # API key not configured - open access (dev mode)
            return f(*args, **kwargs)

        auth_header = request.headers.get("Authorization", "")
        api_key_header = request.headers.get("X-API-Key", "")

        # Check Bearer token or X-API-Key header
        if auth_header.startswith("Bearer "):
            provided_key = auth_header[7:]
        else:
            provided_key = api_key_header

        if not provided_key or provided_key != API_KEY:
            return jsonify({"error": "Unauthorized", "message": "Invalid or missing API key"}), 401

        return f(*args, **kwargs)
    return decorated


def verify_shipday_webhook(f):
    """Decorator to verify Shipday webhook token from multiple headers."""
    @wraps(f)
    def decorated(*args, **kwargs):
        if not SHIPDAY_WEBHOOK_SECRET:
            logger.warning("Webhook secret not configured, skipping verification")
            return f(*args, **kwargs)

        # Check multiple headers for the webhook token
        webhook_token = request.headers.get("X-Webhook-Token", "")
        shipday_token = request.headers.get("Token", "")
        shipday_signature = request.headers.get("X-Shipday-Signature", "")
        auth_header = request.headers.get("Authorization", "")

        # Extract token from Authorization header (Bearer token or raw)
        auth_token = ""
        if auth_header.startswith("Bearer "):
            auth_token = auth_header[7:]
        else:
            auth_token = auth_header

        # Check if any of the provided tokens match the secret
        provided_tokens = [webhook_token, shipday_token, shipday_signature, auth_token]
        token_valid = any(
            token and hmac.compare_digest(token, SHIPDAY_WEBHOOK_SECRET)
            for token in provided_tokens
        )

        if not token_valid:
            logger.warning("Invalid webhook token received")
            return jsonify({"error": "Unauthorized", "message": "Invalid or missing webhook token"}), 401

        return f(*args, **kwargs)
    return decorated


@app.errorhandler(Exception)
def handle_exception(e):
    """Global exception handler."""
    if isinstance(e, HTTPException):
        return jsonify({"error": e.name, "message": e.description}), e.code

    logger.exception("Unhandled exception")
    return jsonify({
        "error": "Internal Server Error",
        "message": "An unexpected error occurred"
    }), 500


# Initialize integration lazily
_integration: Optional[AVSShipdayIntegration] = None

# Bulk-submit job tracking
_batch_jobs: Dict[str, Dict] = {}
_batch_lock = threading.Lock()
_batch_executor = ThreadPoolExecutor(max_workers=4)
BULK_SUBMIT_MAX = 1000


def get_integration() -> AVSShipdayIntegration:
    """Get or create the AVS-Shipday integration instance."""
    global _integration
    if _integration is None:
        if not SHIPDAY_API_KEY:
            raise ValueError("SHIPDAY_API_KEY environment variable is required")
        if not AVS_VENDOR_ID:
            raise ValueError("AVS_VENDOR_ID environment variable is required")
        if not AVS_SUBSCRIPTION_KEY:
            raise ValueError("AVS_SUBSCRIPTION_KEY environment variable is required")

        _integration = AVSShipdayIntegration(
            shipday_api_key=SHIPDAY_API_KEY,
            avs_vendor_id=AVS_VENDOR_ID,
            avs_subscription_key=AVS_SUBSCRIPTION_KEY,
            avs_base_url=AVS_BASE_URL
        )
    return _integration


# Health check endpoint
@app.route("/health", methods=["GET"])
def health_check():
    """Health check endpoint for load balancers.
    ---
    tags:
      - Health
    responses:
      200:
        description: Service is healthy
        schema:
          type: object
          properties:
            status:
              type: string
              example: healthy
            timestamp:
              type: string
              example: "2025-01-25T10:00:00"
            service:
              type: string
              example: avs-shipday-integration
            version:
              type: string
              example: "2.0.0"
    """
    return jsonify({
        "status": "healthy",
        "timestamp": datetime.utcnow().isoformat(),
        "service": "avs-shipday-integration",
        "version": "2.0.0"
    })


@app.route("/", methods=["GET"])
def root():
    """Root endpoint with API information."""
    return jsonify({
        "service": "AVS-Shipday Integration API",
        "version": "2.0.0",
        "description": "Bidirectional integration between AVS and Shipday",
        "endpoints": {
            "health": "/health",
            "docs": "/docs",
            "avs_webhook": "/api/v1/avs/webhook",
            "submit_verification": "/api/v1/avs/submit-verification",
            "vendor_submit": "/vendor/address-verification/submit",
            "vendor_bulk_submit": "/vendor/address-verification/bulk-submit",
            "vendor_bulk_status": "/vendor/address-verification/bulk-submit/<batch_id>",
            "check_status": "/vendor/address-verification/status/<reference>",
            "get_order": "/api/v1/orders/<order_id>",
            "list_orders": "/api/v1/orders",
            "shipday_webhook": "/webhooks/shipday"
        }
    })


# ==================== AVS INTEGRATION ENDPOINTS ====================

@app.route("/api/v1/avs/webhook", methods=["POST"])
@require_api_key
def avs_webhook():
    """Handle incoming address verification requests from AVS.
    ---
    tags:
      - AVS Integration
    security:
      - ApiKeyAuth: []
      - BearerAuth: []
    parameters:
      - in: body
        name: body
        required: true
        schema:
          type: object
          required:
            - vendorId
            - addressVerificationResponses
          properties:
            vendorId:
              type: string
              description: Vendor ID (GUID)
              example: "12345678-1234-1234-1234-123456789012"
            addressVerificationResponses:
              type: array
              items:
                type: object
                properties:
                  activityId:
                    type: string
                    example: "ACT-001"
                  customerName:
                    type: string
                    example: "John Doe"
                  address:
                    type: string
                    example: "123 Main Street, Lagos, Nigeria"
                  visitDate:
                    type: string
                    example: "2025-01-28T10:00:00Z"
                  additionalComments:
                    type: string
    responses:
      200:
        description: Request processed successfully
        schema:
          type: object
          properties:
            status:
              type: string
              example: success
            message:
              type: string
            requestId:
              type: string
            createdTasks:
              type: array
              items:
                type: object
      400:
        description: Bad request - invalid payload
      401:
        description: Unauthorized - invalid or missing API key
      500:
        description: Server error
    """
    data = request.get_json()
    if not data:
        return jsonify({
            "status": "error",
            "message": "Request body is required",
            "requestId": None
        }), 400

    try:
        integration = get_integration()
        result = integration.handle_avs_request(data)

        status_code = 200 if result.get("status") == "success" else 400
        return jsonify(result), status_code

    except ValueError as e:
        return jsonify({
            "status": "error",
            "message": str(e),
            "requestId": None
        }), 500


@app.route("/api/v1/avs/submit-verification", methods=["POST"])
@require_api_key
def submit_verification():
    """Submit completed verification result back to AVS.
    ---
    tags:
      - AVS Integration
    security:
      - ApiKeyAuth: []
      - BearerAuth: []
    parameters:
      - in: body
        name: body
        required: true
        schema:
          type: object
          required:
            - activityId
            - verificationDetails
          properties:
            activityId:
              type: string
              description: Original activity ID from AVS
              example: "ACT-001"
            shipdayOrderId:
              type: string
              description: Shipday order ID (optional, will fetch order data)
              example: "12345"
            verificationDetails:
              type: object
              required:
                - customerName
                - address
                - addressExists
              properties:
                customerName:
                  type: string
                  example: "John Doe"
                address:
                  type: string
                  example: "123 Main Street, Lagos, Nigeria"
                visitDate:
                  type: string
                  example: "2025-01-28T10:00:00Z"
                addressExists:
                  type: boolean
                  example: true
                isResidentialAddress:
                  type: boolean
                  example: true
                isCustomerResidence:
                  type: boolean
                  example: true
                isCustomerKnown:
                  type: boolean
                  example: false
                relationshipWithPersonMet:
                  type: string
                  example: "Self"
                nameOfPersonMet:
                  type: string
                  example: "John Doe"
                easeOfLocation:
                  type: string
                  enum: [Easy, Medium, Hard]
                  example: "Easy"
                comments:
                  type: string
                additionalComments:
                  type: string
                metOthers:
                  type: boolean
                  example: false
                verificationStatus:
                  type: integer
                  description: "1=PENDING, 2=SUCCESS, 3=FAILED, 4=RETURNED"
                  example: 2
                reportUrl:
                  type: string
                  example: "https://example.com/report/123"
                photos:
                  type: array
                  items:
                    type: object
                    properties:
                      fileName:
                        type: string
                      base64Content:
                        type: string
                      contentType:
                        type: string
                      caption:
                        type: string
                      timestamp:
                        type: string
                      latitude:
                        type: string
                      longitude:
                        type: string
    responses:
      200:
        description: Verification submitted successfully
        schema:
          type: object
          properties:
            success:
              type: boolean
            status_code:
              type: integer
            message:
              type: string
      400:
        description: Bad request - missing required fields
      401:
        description: Unauthorized
      500:
        description: Server error
    """
    data = request.get_json()
    if not data:
        return jsonify({
            "success": False,
            "message": "Request body is required"
        }), 400

    activity_id = data.get("activityId")
    verification_details = data.get("verificationDetails", {})

    if not activity_id:
        return jsonify({
            "success": False,
            "message": "activityId is required"
        }), 400

    if not verification_details:
        return jsonify({
            "success": False,
            "message": "verificationDetails is required"
        }), 400

    try:
        integration = get_integration()

        # Get Shipday order data if order ID provided
        shipday_order_data = {}
        shipday_order_id = data.get("shipdayOrderId")
        if shipday_order_id:
            order_data = integration.get_shipday_order(shipday_order_id)
            if order_data:
                shipday_order_data = order_data

        # Submit to AVS
        result = integration.submit_verification_result(
            activity_id=activity_id,
            shipday_order_data=shipday_order_data,
            verification_details=verification_details
        )

        status_code = 200 if result.get("success") else 400
        return jsonify(result), status_code

    except ValueError as e:
        return jsonify({
            "success": False,
            "message": str(e)
        }), 500


@app.route("/api/v1/avs/validate-payload", methods=["POST"])
@require_api_key
def validate_avs_payload():
    """Validate an AVS payload before submission.
    ---
    tags:
      - AVS Integration
    security:
      - ApiKeyAuth: []
      - BearerAuth: []
    parameters:
      - in: body
        name: body
        required: true
        schema:
          type: object
    responses:
      200:
        description: Validation result
        schema:
          type: object
          properties:
            valid:
              type: boolean
            errors:
              type: array
              items:
                type: string
      400:
        description: Bad request
      401:
        description: Unauthorized
    """
    data = request.get_json()
    if not data:
        return jsonify({
            "valid": False,
            "errors": ["Request body is required"]
        }), 400

    is_valid, errors = AVSShipdayIntegration.validate_avs_payload(data)

    return jsonify({
        "valid": is_valid,
        "errors": errors
    })


# ==================== VENDOR ENDPOINT (Legacy) ====================

@app.route("/vendor/address-verification/submit", methods=["POST"])
@require_api_key
def vendor_address_verification_submit():
    """Submit address verification request or response.

    Accepts two payload formats:
    1. New AVS format (has customer_reference) - creates a Shipday delivery order.
    2. Legacy format (has vendorId) - submits completed verification results to AVS.
    ---
    tags:
      - AVS Integration
    security:
      - ApiKeyAuth: []
      - BearerAuth: []
    parameters:
      - in: body
        name: body
        required: true
        schema:
          type: object
          properties:
            customer_reference:
              type: string
              description: "New AVS format: unique reference for this verification request"
              example: "CUST-20260202-001"
            verification_type:
              type: string
              description: "New AVS format: type of verification"
              example: "AddressVerification"
            subject_first_name:
              type: string
              example: "Test1"
            subject_middle_name:
              type: string
              example: "Tester3"
            subject_last_name:
              type: string
              example: "Tester"
            subject_email:
              type: string
              example: "test@example.com"
            subject_phone:
              type: string
              example: "+2348012345678"
            subject_date_of_birth:
              type: string
              example: "1992-07-15"
            address_street:
              type: string
              example: "No. 12 Peace Avenue"
            address_city:
              type: string
              example: "Ikeja"
            address_state:
              type: string
              example: "Lagos"
            address_lga:
              type: string
              example: "Ikeja"
            address_landmark:
              type: string
              example: "Near Ikeja City Mall"
            address_postal_code:
              type: string
              example: "100271"
            address_country:
              type: string
              example: "Nigeria"
            fullAddress:
              type: string
              description: "New AVS format: pre-formatted complete address string. When provided, takes precedence over the individual address_* fields."
              example: "45 Aminu Kano Crescent, Wuse II, Abuja, FCT 900288, Nigeria"
            additionalInformation:
              type: string
              description: "New AVS format: extra notes or landmarks to assist the field agent (e.g. house colour, gate description)."
              example: "House with Green Color"
            vendorId:
              type: string
              description: "Legacy format: Vendor ID (GUID)"
              example: "9773FC2D-8DC2-40E6-B272-71AC04719FBD"
            addressVerificationResponses:
              type: array
              description: "Legacy format: completed verification results"
              items:
                type: object
                required:
                  - activityId
                  - customerName
                  - address
                  - visitDate
                  - addressExists
                  - isResidentialAddress
                  - isCustomerResidence
                  - isCustomerKnown
                  - relationshipWithPersonMet
                  - nameOfPersonMet
                  - easeOfLocation
                  - comments
                  - receivedDate
                  - verificationStatus
                  - addressMedia
                  - reportUrl
                properties:
                  activityId:
                    type: string
                  customerName:
                    type: string
                  address:
                    type: string
                  visitDate:
                    type: string
                  addressExists:
                    type: boolean
                  isResidentialAddress:
                    type: boolean
                  isCustomerResidence:
                    type: boolean
                  isCustomerKnown:
                    type: boolean
                  relationshipWithPersonMet:
                    type: string
                  nameOfPersonMet:
                    type: string
                  easeOfLocation:
                    type: string
                  comments:
                    type: string
                  receivedDate:
                    type: string
                  verificationStatus:
                    type: integer
                    description: "1=PENDING, 2=SUCCESS, 3=FAILED, 4=RETURNED"
                  addressMedia:
                    type: array
                    items:
                      type: object
                  reportUrl:
                    type: string
    responses:
      200:
        description: Verification submitted successfully
        schema:
          type: object
          properties:
            success:
              type: boolean
            status_code:
              type: integer
            message:
              type: string
      400:
        description: Bad request - missing required fields or validation failed
      401:
        description: Unauthorized
      500:
        description: Server error
    """
    data = request.get_json()
    if not data:
        return jsonify({
            "success": False,
            "status_code": 400,
            "message": "Request body is required"
        }), 400

    try:
        integration = get_integration()

        # Detect payload format - new AVS format has customer_reference
        if "customer_reference" in data:
            # New AVS format - create Shipday order
            result = integration.handle_avs_request(data)

            if result.get("status") == "success":
                return jsonify({
                    "success": True,
                    "status_code": 200,
                    "message": result.get("message"),
                    "reference": result.get("requestId"),
                    "createdTasks": result.get("createdTasks", [])
                }), 200
            else:
                return jsonify({
                    "success": False,
                    "status_code": 400,
                    "message": result.get("message")
                }), 400

        # Legacy format - requires vendorId and addressVerificationResponses
        vendor_id = data.get("vendorId")
        verification_responses = data.get("addressVerificationResponses", [])

        if not vendor_id:
            return jsonify({
                "success": False,
                "status_code": 400,
                "message": "vendorId is required"
            }), 400

        if not verification_responses:
            return jsonify({
                "success": False,
                "status_code": 400,
                "message": "addressVerificationResponses is required and must not be empty"
            }), 400

        # Validate the payload
        is_valid, errors = AVSShipdayIntegration.validate_avs_payload(data)
        if not is_valid:
            return jsonify({
                "success": False,
                "status_code": 400,
                "message": "Validation failed",
                "errors": errors
            }), 400

        # Process each verification response
        results = []
        for response in verification_responses:
            activity_id = response.get("activityId")

            # Build verification details from the response
            verification_details = {
                "customerName": response.get("customerName", ""),
                "address": response.get("address", ""),
                "visitDate": response.get("visitDate", ""),
                "addressExists": response.get("addressExists", True),
                "isResidentialAddress": response.get("isResidentialAddress", True),
                "isCustomerResidence": response.get("isCustomerResidence", True),
                "isCustomerKnown": response.get("isCustomerKnown", False),
                "relationshipWithPersonMet": response.get("relationshipWithPersonMet", ""),
                "nameOfPersonMet": response.get("nameOfPersonMet", ""),
                "easeOfLocation": response.get("easeOfLocation", "Medium"),
                "comments": response.get("comments", ""),
                "verificationStatus": response.get("verificationStatus", VerificationStatus.SUCCESS.value),
                "reportUrl": response.get("reportUrl", ""),
                "photos": []
            }

            # Convert addressMedia to photos format
            address_media = response.get("addressMedia", [])
            for media in address_media:
                verification_details["photos"].append({
                    "fileName": media.get("fileName", "photo.jpg"),
                    "base64Content": media.get("contentBase64", ""),
                    "contentType": media.get("contentType", "image/jpeg"),
                    "latitude": float(media.get("latitude", 0) or 0),
                    "longitude": float(media.get("longitude", 0) or 0)
                })

            # Submit to AVS
            result = integration.submit_verification_result(
                activity_id=activity_id,
                shipday_order_data={},
                verification_details=verification_details
            )
            results.append({
                "activityId": activity_id,
                "result": result
            })

        # Check if all submissions were successful
        all_success = all(r["result"].get("success", False) for r in results)

        return jsonify({
            "success": all_success,
            "status_code": 200 if all_success else 207,
            "message": "All verifications submitted successfully" if all_success else "Some verifications failed",
            "results": results
        }), 200 if all_success else 207

    except ValueError as e:
        return jsonify({
            "success": False,
            "status_code": 500,
            "message": str(e)
        }), 500


# ==================== REFERENCE STATUS ENDPOINT ====================

@app.route("/vendor/address-verification/status/<reference>", methods=["GET"])
@require_api_key
def check_verification_status(reference: str):
    """Check whether an address verification request was received for a given reference.
    ---
    tags:
      - AVS Integration
    security:
      - ApiKeyAuth: []
      - BearerAuth: []
    parameters:
      - in: path
        name: reference
        type: string
        required: true
        description: The customer_reference (unique reference number) sent by AVS
        example: "CUST-20260202-001"
    responses:
      200:
        description: Verification request found
        schema:
          type: object
          properties:
            found:
              type: boolean
              example: true
            reference:
              type: string
              example: "CUST-20260202-001"
            shipday_order_id:
              type: string
              example: "98765"
            message:
              type: string
              example: "Verification request received and dispatched"
      404:
        description: No verification request found for this reference
        schema:
          type: object
          properties:
            found:
              type: boolean
              example: false
            reference:
              type: string
            message:
              type: string
      401:
        description: Unauthorized
    """
    shipday_order_id = order_cache.lookup_by_activity_id(reference)

    if shipday_order_id is None:
        return jsonify({
            "found": False,
            "reference": reference,
            "message": "No verification request found for this reference"
        }), 404

    return jsonify({
        "found": True,
        "reference": reference,
        "shipday_order_id": shipday_order_id,
        "message": "Verification request received and dispatched"
    }), 200


# ==================== ORDER MANAGEMENT ENDPOINTS ====================

@app.route("/api/v1/orders/<order_id>", methods=["GET"])
@require_api_key
def get_order(order_id: str):
    """Get order details from Shipday.
    ---
    tags:
      - Orders
    security:
      - ApiKeyAuth: []
      - BearerAuth: []
    parameters:
      - in: path
        name: order_id
        type: string
        required: true
        description: Shipday order number (AVS activityId) or numeric Shipday order ID
    responses:
      200:
        description: Order details
      401:
        description: Unauthorized
      404:
        description: Order not found
      429:
        description: Shipday rate limit hit — retry shortly
      500:
        description: Configuration error
      502:
        description: Shipday returned an unexpected error
    """
    try:
        integration = get_integration()

        # Shipday looks orders up by order number; translate numeric IDs via our cache
        order_ref = order_id
        if order_id.isdigit():
            order_ref = order_cache.lookup(order_id) or order_id

        status_code, order_data = integration.fetch_shipday_order(order_ref)

        if status_code == 200 and order_data:
            return jsonify(order_data)
        if status_code in (200, 404):
            return jsonify({"error": "Not Found", "message": "Order not found", "order_ref": order_ref}), 404
        return _shipday_error_response(status_code, order_data)

    except ValueError as e:
        return jsonify({"error": "Configuration Error", "message": str(e)}), 500


def _shipday_error_response(status_code: int, body):
    """Surface a Shipday failure instead of masking it as an empty/404 result."""
    if status_code == 429:
        return jsonify({
            "error": "Rate Limited",
            "message": "Shipday rate limit hit — retry in a few seconds",
            "shipday_status": 429
        }), 429
    return jsonify({
        "error": "Shipday Error",
        "message": "Shipday request failed" if status_code else "Could not reach Shipday",
        "shipday_status": status_code or None,
        "shipday_response": body
    }), 502


def _to_shipday_time(value: str, end_of_day: bool = False) -> str:
    """Normalise YYYY-MM-DD or ISO-8601 input to Shipday's UTC format."""
    if len(value) == 10:
        return f"{value}T23:59:59Z" if end_of_day else f"{value}T00:00:00Z"
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


@app.route("/api/v1/orders", methods=["GET"])
@require_api_key
def list_orders():
    """List Shipday orders placed within a date range.
    ---
    tags:
      - Orders
    security:
      - ApiKeyAuth: []
      - BearerAuth: []
    parameters:
      - in: query
        name: start_date
        type: string
        description: Start date (YYYY-MM-DD or ISO-8601 UTC). Defaults to 24 hours ago
      - in: query
        name: end_date
        type: string
        description: End date (YYYY-MM-DD or ISO-8601 UTC). Defaults to now
      - in: query
        name: status
        type: string
        description: >
          Optional Shipday order status filter, e.g. NOT_ASSIGNED, STARTED,
          ALREADY_DELIVERED, FAILED_DELIVERY. "completed" is accepted as ALREADY_DELIVERED
      - in: query
        name: limit
        type: integer
        description: Max orders to return (1-1000, default 100)
      - in: query
        name: offset
        type: integer
        description: Number of orders to skip (default 0)
    responses:
      200:
        description: List of orders
      400:
        description: Invalid parameters
      401:
        description: Unauthorized
      429:
        description: Shipday rate limit hit — retry shortly
      500:
        description: Configuration error
      502:
        description: Shipday returned an unexpected error
    """
    now = datetime.utcnow()
    try:
        start_time = _to_shipday_time(request.args["start_date"]) if request.args.get("start_date") \
            else (now - timedelta(hours=24)).strftime("%Y-%m-%dT%H:%M:%SZ")
        end_time = _to_shipday_time(request.args["end_date"], end_of_day=True) if request.args.get("end_date") \
            else now.strftime("%Y-%m-%dT%H:%M:%SZ")
        limit = int(request.args.get("limit", 100))
        offset = int(request.args.get("offset", 0))
    except ValueError as e:
        return jsonify({"error": "Bad Request", "message": f"Invalid parameter: {e}"}), 400

    if not 1 <= limit <= 1000 or offset < 0:
        return jsonify({"error": "Bad Request", "message": "limit must be 1-1000 and offset >= 0"}), 400

    status = (request.args.get("status") or "").strip().upper() or None
    if status == "COMPLETED":
        status = "ALREADY_DELIVERED"

    try:
        integration = get_integration()
        status_code, orders = integration.query_shipday_orders(
            start_time, end_time, status,
            start_cursor=offset + 1, end_cursor=offset + limit
        )

        if status_code != 200 or not isinstance(orders, list):
            return _shipday_error_response(status_code, orders)

        return jsonify({
            "success": True,
            "start_time": start_time,
            "end_time": end_time,
            "status": status,
            "offset": offset,
            "count": len(orders),
            "orders": orders
        })

    except ValueError as e:
        return jsonify({"error": "Configuration Error", "message": str(e)}), 500


# ==================== SHIPDAY WEBHOOK HANDLER ====================

@app.route("/webhooks/shipday", methods=["POST"])
@verify_shipday_webhook
def shipday_webhook():
    """Handle Shipday webhook events.
    ---
    tags:
      - Webhooks
    parameters:
      - in: header
        name: X-Webhook-Token
        type: string
        description: Webhook verification token
      - in: header
        name: X-Shipday-Signature
        type: string
        description: Alternative Shipday signature header
      - in: body
        name: body
        required: true
        schema:
          type: object
          properties:
            event:
              type: string
              enum: [order.status.changed, order.assigned, order.picked_up, order.delivered, carrier.location.updated]
              example: "order.status.changed"
            orderId:
              type: string
              example: "12345"
            newStatus:
              type: string
            oldStatus:
              type: string
            carrier:
              type: object
            timestamp:
              type: string
    responses:
      200:
        description: Webhook processed successfully
      400:
        description: Bad request - no payload
      401:
        description: Unauthorized - invalid webhook token
      500:
        description: Processing error
    """
    data = request.get_json()
    if not data:
        return jsonify({"error": "Bad Request", "message": "No payload"}), 400

    event_type = data.get("event")
    logger.info(f"Received Shipday webhook: {event_type}")

    # Process different event types (Shipday uses uppercase event names)
    handlers = {
        "ORDER_INSERTED": handle_order_inserted,
        "ORDER_ASSIGNED": handle_order_assigned,
        "ORDER_PICKED_UP": handle_order_picked_up,
        "ORDER_DELIVERED": handle_order_delivered,
        "ORDER_COMPLETED": handle_order_completed,
        "ORDER_FAILED": handle_order_failed,
        "ORDER_INCOMPLETE": handle_order_incomplete,
        "ORDER_DELETE": handle_order_delete,
        "ORDER_STATUS_CHANGED": handle_status_change,
    }

    handler = handlers.get(event_type)
    if handler:
        try:
            result = handler(data)
            return jsonify({"success": True, "result": result})
        except Exception as e:
            logger.exception(f"Error handling webhook {event_type}")
            return jsonify({"error": "Processing Error", "message": str(e)}), 500
    else:
        logger.warning(f"Unhandled webhook event: {event_type}")
        return jsonify({"success": True, "message": "Event acknowledged but not processed"})


def handle_order_inserted(data: Dict) -> Dict:
    """Handle order inserted event - cache order_id → order_number for future DELETE lookups."""
    logger.info(f"ORDER_INSERTED raw payload: {json.dumps(data)}")
    order = data.get("order", {})
    order_id = order.get("id")
    order_number = order.get("order_number")

    if order_id and order_number:
        order_cache.store(str(order_id), str(order_number))
        logger.info(f"ORDER_INSERTED: cached {order_id} → {order_number}")
    else:
        logger.warning(f"ORDER_INSERTED: missing order_id={order_id} or order_number={order_number}, cannot cache")

    return {"order_id": order_id, "order_number": order_number}


def handle_status_change(data: Dict) -> Dict:
    """Handle order status change event."""
    order = data.get("order", {})
    order_id = order.get("id")
    order_number = order.get("order_number")
    order_status = data.get("order_status")
    delivery = data.get("delivery_details", {})
    tracking_url = data.get("trackingUrl", "")
    timestamp = data.get("timestamp")

    logger.info(f"Order {order_id} ({order_number}) status changed to: {order_status}")

    # When Shipday sets status back to "Pending", treat as returned to AVS
    if order_status and order_status.lower() == "pending":
        activity_id = order_number
        if not activity_id:
            logger.error(f"Order {order_id} has no order_number, cannot submit RETURNED to AVS")
            return {"order_id": order_id, "order_number": order_number, "status": order_status}

        visit_date = datetime.utcnow().isoformat() + 'Z'
        if timestamp:
            try:
                visit_date = datetime.utcfromtimestamp(int(timestamp) / 1000).isoformat() + 'Z'
            except (ValueError, TypeError, OSError):
                pass

        verification_details = {
            "customerName": delivery.get("name", ""),
            "address": delivery.get("address", ""),
            "visitDate": visit_date,
            "verificationStatus": VerificationStatus.RETURNED.value,
            "comments": f"Verification returned - order status set to Pending",
            "reportUrl": tracking_url or "",
            "addressExists": False,
            "isResidentialAddress": False,
            "isCustomerResidence": False,
            "isCustomerKnown": False,
            "relationshipWithPersonMet": "Not applicable",
            "nameOfPersonMet": "Not applicable",
            "easeOfLocation": "Hard",
            "photos": []
        }

        logger.info(f"[Phase 2] Submitting RETURNED result to AVS for activityId: {activity_id} (status changed to Pending)")
        try:
            integration = get_integration()
            avs_result = integration.submit_verification_result(
                activity_id=activity_id,
                shipday_order_data={},
                verification_details=verification_details
            )
            logger.info(f"[Phase 2] AVS submission result: success={avs_result.get('success')}, status={avs_result.get('status_code')}")
            return {
                "order_id": order_id,
                "order_number": order_number,
                "status": order_status,
                "avs_submitted": avs_result.get("success", False),
                "avs_status_code": avs_result.get("status_code")
            }
        except Exception as e:
            logger.error(f"[Phase 2] Error submitting RETURNED to AVS for order {order_id}: {e}")
            return {"order_id": order_id, "order_number": order_number, "status": order_status, "avs_error": str(e)}

    return {"order_id": order_id, "order_number": order_number, "status": order_status}


def handle_order_assigned(data: Dict) -> Dict:
    """Handle order assigned to carrier event."""
    order = data.get("order", {})
    order_id = order.get("id")
    order_number = order.get("order_number")
    delivery = data.get("delivery_details", {})

    logger.info(f"Order {order_id} ({order_number}) assigned - delivering to {delivery.get('name')}")

    return {"order_id": order_id, "order_number": order_number, "delivery_to": delivery.get("name")}


def handle_order_picked_up(data: Dict) -> Dict:
    """Handle order picked up event."""
    order = data.get("order", {})
    order_id = order.get("id")
    order_number = order.get("order_number")
    timestamp = data.get("timestamp")
    pickup = data.get("pickup_details", {})

    logger.info(f"Order {order_id} ({order_number}) picked up from {pickup.get('name')}")

    return {"order_id": order_id, "order_number": order_number, "pickup_time": timestamp}


def _extract_pod_photos_from_shipday_order(order_data, label="Phase 2"):
    """Extract and download POD photos from a Shipday API order response.
    Shipday returns photos in proofOfDelivery.imageUrls (and optionally signaturePath)."""
    photos = []
    proof = order_data.get("proofOfDelivery") or {}
    image_urls = proof.get("imageUrls") or []
    signature_url = proof.get("signaturePath")

    all_urls = list(image_urls)
    if signature_url and isinstance(signature_url, str) and signature_url.startswith("http"):
        all_urls.append(signature_url)

    logger.info(f"[{label}] Found {len(image_urls)} POD image(s) + {'1 signature' if signature_url else 'no signature'}")
    for idx, url in enumerate(all_urls):
        if isinstance(url, str) and url.startswith("http"):
            base64_content, content_type = AVSShipdayIntegration.download_image_to_base64(url)
            if base64_content:
                fname = "signature.jpg" if idx >= len(image_urls) else f"pod_{idx + 1}.jpg"
                photos.append({
                    "fileName": fname,
                    "base64Content": base64_content,
                    "contentType": content_type,
                    "latitude": float(proof.get("latitude") or 0),
                    "longitude": float(proof.get("longitude") or 0)
                })
    return photos


def _process_and_submit_to_avs(order_id, activity_id, delivery, visit_date,
                                tracking_url, comments, verification_status,
                                delay_seconds=0):
    """Fetch fresh POD photos from Shipday API then submit to AVS.
    Designed to run in a background thread. Waits delay_seconds before fetching."""
    if delay_seconds > 0:
        logger.info(f"[Phase 2] Waiting {delay_seconds}s for POD photos to upload for order {order_id}")
        time.sleep(delay_seconds)

    try:
        integration = get_integration()

        # Fetch fresh order data using order_number (UUID = activity_id) — Shipday returns
        # 404 for numeric IDs on completed orders, but UUID order numbers work fine.
        photos = []
        raw = integration.get_shipday_order(str(activity_id))
        if raw:
            # Shipday returns a list when queried by order number
            fresh_order = raw[0] if isinstance(raw, list) and raw else raw
            photos = _extract_pod_photos_from_shipday_order(fresh_order)
            logger.info(f"[Phase 2] Fetched order {order_id} from Shipday API — {len(photos)} photo(s) downloaded")
        else:
            logger.warning(f"[Phase 2] Could not fetch order {order_id} from Shipday API — proceeding without photos")

        verification_details = {
            "customerName": delivery.get("name", ""),
            "address": delivery.get("address", ""),
            "visitDate": visit_date,
            "verificationStatus": verification_status,
            "comments": comments,
            "reportUrl": tracking_url or "",
            "addressExists": True,
            "isResidentialAddress": True,
            "isCustomerResidence": True,
            "isCustomerKnown": verification_status == VerificationStatus.SUCCESS.value,
            "relationshipWithPersonMet": "Self",
            "nameOfPersonMet": delivery.get("name", "Not specified"),
            "easeOfLocation": "Medium",
            "photos": photos
        }

        logger.info(f"[Phase 2] Submitting to AVS for activityId: {activity_id} with {len(photos)} photo(s)")
        # Runs in a background thread, so retry AVS outages here; the sweep catches anything still missing
        avs_result = integration.submit_verification_result(
            activity_id=activity_id,
            shipday_order_data={},
            verification_details=verification_details,
            max_attempts=3
        )
        logger.info(f"[Phase 2] AVS submission result: success={avs_result.get('success')}, "
                    f"status={avs_result.get('status_code')}, attempts={avs_result.get('attempts')}")
        return avs_result

    except Exception as e:
        logger.error(f"[Phase 2] Error in deferred AVS submission for order {order_id}: {e}")
        return {"success": False, "error": str(e)}


def handle_order_delivered(data: Dict) -> Dict:
    """Handle order delivered event - auto-submit verification result to AVS."""
    order = data.get("order", {})
    order_id = order.get("id")
    order_number = order.get("order_number")
    timestamp = data.get("timestamp")
    delivery = data.get("delivery_details", {})
    delivery_note = data.get("delivery_note", "")
    tracking_url = data.get("trackingUrl", "")

    logger.info(f"Order {order_id} ({order_number}) DELIVERED to {delivery.get('name')} — will fetch PODs in 60s")

    activity_id = order_number
    if not activity_id:
        logger.error(f"Order {order_id} has no order_number, cannot submit to AVS")
        return {"order_id": order_id, "error": "No order_number/activityId"}

    visit_date = datetime.utcnow().isoformat() + 'Z'
    if timestamp:
        try:
            visit_date = datetime.utcfromtimestamp(int(timestamp) / 1000).isoformat() + 'Z'
        except (ValueError, TypeError, OSError):
            pass

    threading.Thread(
        target=_process_and_submit_to_avs,
        args=(order_id, activity_id, delivery, visit_date, tracking_url,
              AVS_SUCCESS_COMMENT,
              VerificationStatus.SUCCESS.value, 60),
        daemon=True
    ).start()

    return {
        "order_id": order_id,
        "order_number": order_number,
        "delivery_time": timestamp,
        "delivery_address": delivery.get("address"),
        "avs_submission": "deferred_60s"
    }


def handle_order_failed(data: Dict) -> Dict:
    """Handle order failed event - auto-submit failed verification to AVS."""
    order = data.get("order", {})
    order_id = order.get("id")
    order_number = order.get("order_number")
    order_status = data.get("order_status")
    delivery = data.get("delivery_details", {})
    delivery_note = data.get("delivery_note", "")
    timestamp = data.get("timestamp")
    tracking_url = data.get("trackingUrl", "")
    pods = data.get("pods", [])

    logger.warning(f"Order {order_id} ({order_number}) FAILED - status: {order_status}, delivery to: {delivery.get('name')}, note: {delivery_note}")

    # order_number IS the activityId
    activity_id = order_number

    if not activity_id:
        logger.error(f"Order {order_id} has no order_number, cannot submit to AVS")
        return {"order_id": order_id, "error": "No order_number/activityId"}

    # Convert timestamp (epoch ms) to ISO format
    visit_date = datetime.utcnow().isoformat() + 'Z'
    if timestamp:
        try:
            visit_date = datetime.utcfromtimestamp(int(timestamp) / 1000).isoformat() + 'Z'
        except (ValueError, TypeError, OSError):
            pass

    # Process any proof-of-delivery photos (may have none for failed orders)
    photos = []
    try:
        integration = get_integration()
        for idx, pod_url in enumerate(pods):
            if isinstance(pod_url, str) and pod_url.startswith("http"):
                base64_content, content_type = AVSShipdayIntegration.download_image_to_base64(pod_url)
                if base64_content:
                    photos.append({
                        "fileName": f"pod_{idx + 1}.jpg",
                        "base64Content": base64_content,
                        "contentType": content_type,
                        "latitude": 0.0,
                        "longitude": 0.0
                    })
    except Exception as e:
        logger.error(f"Error processing POD photos: {e}")
        integration = get_integration()

    comments = AVS_FAILURE_COMMENT

    # Build verification details
    verification_details = {
        "customerName": delivery.get("name", ""),
        "address": delivery.get("address", ""),
        "visitDate": visit_date,
        "verificationStatus": VerificationStatus.FAILED.value,
        "comments": comments,
        "reportUrl": tracking_url or "",
        "addressExists": False,
        "isResidentialAddress": False,
        "isCustomerResidence": False,
        "isCustomerKnown": False,
        "relationshipWithPersonMet": "Not applicable",
        "nameOfPersonMet": "Not applicable",
        "easeOfLocation": "Hard",
        "photos": photos
    }

    # Submit to AVS
    logger.info(f"[Phase 2] Submitting failed result to AVS for activityId: {activity_id}")
    avs_result = integration.submit_verification_result(
        activity_id=activity_id,
        shipday_order_data={},
        verification_details=verification_details
    )
    logger.info(f"[Phase 2] AVS submission result: success={avs_result.get('success')}, status={avs_result.get('status_code')}")

    return {
        "order_id": order_id,
        "order_number": order_number,
        "status": order_status,
        "delivery_name": delivery.get("name"),
        "delivery_note": delivery_note,
        "avs_submitted": avs_result.get("success", False),
        "avs_status_code": avs_result.get("status_code")
    }


def handle_order_completed(data: Dict) -> Dict:
    """Handle order completed event - auto-submit successful verification to AVS."""
    order = data.get("order", {})
    order_id = order.get("id")
    order_number = order.get("order_number")
    timestamp = data.get("timestamp")
    delivery = data.get("delivery_details", {})
    delivery_note = data.get("delivery_note", "")
    tracking_url = data.get("trackingUrl", "")

    logger.info(f"Order {order_id} ({order_number}) COMPLETED - delivering to {delivery.get('name')} — will fetch PODs in 60s")

    activity_id = order_number
    if not activity_id:
        logger.error(f"Order {order_id} has no order_number, cannot submit to AVS")
        return {"order_id": order_id, "error": "No order_number/activityId"}

    visit_date = datetime.utcnow().isoformat() + 'Z'
    if timestamp:
        try:
            visit_date = datetime.utcfromtimestamp(int(timestamp) / 1000).isoformat() + 'Z'
        except (ValueError, TypeError, OSError):
            pass

    threading.Thread(
        target=_process_and_submit_to_avs,
        args=(order_id, activity_id, delivery, visit_date, tracking_url,
              AVS_SUCCESS_COMMENT,
              VerificationStatus.SUCCESS.value, 60),
        daemon=True
    ).start()

    return {
        "order_id": order_id,
        "order_number": order_number,
        "delivery_time": timestamp,
        "delivery_address": delivery.get("address"),
        "avs_submission": "deferred_60s"
    }


def handle_order_incomplete(data: Dict) -> Dict:
    """Handle order incomplete event - auto-submit failed verification to AVS."""
    order = data.get("order", {})
    order_id = order.get("id")
    order_number = order.get("order_number")
    order_status = data.get("order_status")
    delivery = data.get("delivery_details", {})
    delivery_note = data.get("delivery_note", "")
    timestamp = data.get("timestamp")
    tracking_url = data.get("trackingUrl", "")
    pods = data.get("pods", [])

    logger.warning(f"Order {order_id} ({order_number}) INCOMPLETE - status: {order_status}, delivery to: {delivery.get('name')}, note: {delivery_note}")

    # order_number IS the activityId
    activity_id = order_number

    if not activity_id:
        logger.error(f"Order {order_id} has no order_number, cannot submit to AVS")
        return {"order_id": order_id, "error": "No order_number/activityId"}

    # Convert timestamp (epoch ms) to ISO format
    visit_date = datetime.utcnow().isoformat() + 'Z'
    if timestamp:
        try:
            visit_date = datetime.utcfromtimestamp(int(timestamp) / 1000).isoformat() + 'Z'
        except (ValueError, TypeError, OSError):
            pass

    # Process any proof-of-delivery photos (may have none for incomplete orders)
    photos = []
    try:
        integration = get_integration()
        for idx, pod_url in enumerate(pods):
            if isinstance(pod_url, str) and pod_url.startswith("http"):
                base64_content, content_type = AVSShipdayIntegration.download_image_to_base64(pod_url)
                if base64_content:
                    photos.append({
                        "fileName": f"pod_{idx + 1}.jpg",
                        "base64Content": base64_content,
                        "contentType": content_type,
                        "latitude": 0.0,
                        "longitude": 0.0
                    })
    except Exception as e:
        logger.error(f"Error processing POD photos: {e}")
        integration = get_integration()

    comments = AVS_FAILURE_COMMENT

    # Build verification details - incomplete = failed verification
    verification_details = {
        "customerName": delivery.get("name", ""),
        "address": delivery.get("address", ""),
        "visitDate": visit_date,
        "verificationStatus": VerificationStatus.FAILED.value,
        "comments": comments,
        "reportUrl": tracking_url or "",
        "addressExists": False,
        "isResidentialAddress": False,
        "isCustomerResidence": False,
        "isCustomerKnown": False,
        "relationshipWithPersonMet": "Not applicable",
        "nameOfPersonMet": "Not applicable",
        "easeOfLocation": "Hard",
        "photos": photos
    }

    # Submit to AVS
    logger.info(f"[Phase 2] Submitting incomplete result to AVS for activityId: {activity_id}")
    avs_result = integration.submit_verification_result(
        activity_id=activity_id,
        shipday_order_data={},
        verification_details=verification_details
    )
    logger.info(f"[Phase 2] AVS submission result: success={avs_result.get('success')}, status={avs_result.get('status_code')}")

    return {
        "order_id": order_id,
        "order_number": order_number,
        "status": order_status,
        "delivery_name": delivery.get("name"),
        "delivery_note": delivery_note,
        "avs_submitted": avs_result.get("success", False),
        "avs_status_code": avs_result.get("status_code")
    }


def handle_order_delete(data: Dict) -> Dict:
    """Handle order deleted event - submit returned verification to AVS."""
    logger.info(f"ORDER_DELETE raw payload: {json.dumps(data)}")

    # ORDER_DELETE payload differs from other events: order_id is top-level,
    # there is no nested "order" object, and no delivery_details.
    order_id = data.get("order_id")
    order_status = data.get("order_status")
    delivery_note = data.get("delivery_note", "")
    timestamp = data.get("timestamp")
    pods = data.get("pods", [])

    logger.warning(f"Order {order_id} DELETED - status: {order_status}, note: {delivery_note}")

    # ORDER_DELETE does not include order_number (activityId).
    # 1. Check local persistent cache (order_cache.py / SQLite on /data)
    # 2. Fall back to Shipday API (may already be purged)
    order_number = None
    delivery = {}
    tracking_url = ""
    integration = get_integration()

    # --- cache lookup ---
    cached_activity_id = order_cache.lookup(str(order_id))
    if cached_activity_id:
        order_number = cached_activity_id
        logger.info(f"Order {order_id}: resolved activityId={order_number} from local cache")
    else:
        # --- Shipday API fallback ---
        try:
            order_data = integration.get_shipday_order(order_id)
            if order_data:
                order_number = order_data.get("orderNumber")
                delivery = order_data.get("deliveryDetails", {})
                tracking_url = order_data.get("trackingUrl", "")
                logger.info(f"Order {order_id}: resolved activityId={order_number} from Shipday API")
            else:
                logger.warning(f"Order {order_id} not found in Shipday API (already purged) and not in cache")
        except Exception as e:
            logger.error(f"Error fetching order {order_id} from Shipday API: {e}")

    # order_number IS the activityId
    activity_id = order_number

    if not activity_id:
        logger.error(f"Order {order_id} has no order_number (not in payload or API), cannot submit to AVS")
        return {"order_id": order_id, "error": "No order_number/activityId - order may be purged before webhook processed"}

    # Convert timestamp (epoch ms) to ISO format
    visit_date = datetime.utcnow().isoformat() + 'Z'
    if timestamp:
        try:
            visit_date = datetime.utcfromtimestamp(int(timestamp) / 1000).isoformat() + 'Z'
        except (ValueError, TypeError, OSError):
            pass

    # Process any proof-of-delivery photos (unlikely for deleted orders)
    photos = []
    try:
        for idx, pod_url in enumerate(pods):
            if isinstance(pod_url, str) and pod_url.startswith("http"):
                base64_content, content_type = AVSShipdayIntegration.download_image_to_base64(pod_url)
                if base64_content:
                    photos.append({
                        "fileName": f"pod_{idx + 1}.jpg",
                        "base64Content": base64_content,
                        "contentType": content_type,
                        "latitude": 0.0,
                        "longitude": 0.0
                    })
    except Exception as e:
        logger.error(f"Error processing POD photos: {e}")

    # Build comments
    delete_reason = delivery_note or order_status or "Order deleted"
    comments = f"Verification returned - order deleted: {delete_reason}"

    # Build verification details - deleted = returned verification
    verification_details = {
        "customerName": delivery.get("name", ""),
        "address": delivery.get("address", ""),
        "visitDate": visit_date,
        "verificationStatus": VerificationStatus.RETURNED.value,
        "comments": comments,
        "reportUrl": tracking_url or "",
        "addressExists": False,
        "isResidentialAddress": False,
        "isCustomerResidence": False,
        "isCustomerKnown": False,
        "relationshipWithPersonMet": "Not applicable",
        "nameOfPersonMet": "Not applicable",
        "easeOfLocation": "Hard",
        "photos": photos
    }

    # Submit to AVS
    logger.info(f"[Phase 2] Submitting deleted/returned result to AVS for activityId: {activity_id}")
    avs_result = integration.submit_verification_result(
        activity_id=activity_id,
        shipday_order_data={},
        verification_details=verification_details
    )
    logger.info(f"[Phase 2] AVS submission result: success={avs_result.get('success')}, status={avs_result.get('status_code')}")

    return {
        "order_id": order_id,
        "order_number": order_number,
        "status": order_status,
        "delivery_name": delivery.get("name"),
        "delivery_note": delivery_note,
        "avs_submitted": avs_result.get("success", False),
        "avs_status_code": avs_result.get("status_code")
    }


# ==================== BULK SUBMIT ENDPOINTS ====================

def _process_bulk_job(batch_id: str, addresses: list) -> None:
    """Background worker: creates a Shipday order for each address in the batch."""
    with _batch_lock:
        _batch_jobs[batch_id]["status"] = "processing"

    results = []
    for idx, address in enumerate(addresses):
        try:
            integration = get_integration()
            result = integration.handle_avs_request(address)
            results.append({
                "index": idx,
                "customer_reference": address.get("customer_reference"),
                "status": result.get("status"),
                "requestId": result.get("requestId"),
                "message": result.get("message"),
                "createdTasks": result.get("createdTasks", [])
            })
        except Exception as e:
            logger.error(f"[Bulk] Error processing index {idx} ({address.get('customer_reference')}): {e}")
            results.append({
                "index": idx,
                "customer_reference": address.get("customer_reference"),
                "status": "error",
                "message": str(e)
            })

    succeeded = sum(1 for r in results if r.get("status") == "success")
    with _batch_lock:
        _batch_jobs[batch_id].update({
            "status": "completed",
            "completed_at": datetime.utcnow().isoformat(),
            "succeeded": succeeded,
            "failed": len(results) - succeeded,
            "results": results
        })
    logger.info(f"[Bulk] Batch {batch_id} done — {succeeded}/{len(results)} succeeded")


@app.route("/vendor/address-verification/bulk-submit", methods=["POST"])
@require_api_key
def bulk_address_verification_submit():
    """Submit a batch of address verification requests (up to 1000 per call).

    Processing happens asynchronously. The response returns immediately with a
    batch_id; poll the status endpoint to track progress.
    ---
    tags:
      - AVS Integration
    security:
      - ApiKeyAuth: []
      - BearerAuth: []
    parameters:
      - in: body
        name: body
        required: true
        schema:
          type: object
          required:
            - addresses
          properties:
            addresses:
              type: array
              minItems: 1
              maxItems: 1000
              description: List of address verification requests (same fields as single submit)
              items:
                type: object
                required:
                  - customer_reference
                properties:
                  customer_reference:
                    type: string
                    example: "CUST-20260202-001"
                  verification_type:
                    type: string
                    example: "AddressVerification"
                  subject_first_name:
                    type: string
                  subject_last_name:
                    type: string
                  address_street:
                    type: string
                  address_city:
                    type: string
                  address_state:
                    type: string
                  address_lga:
                    type: string
                  address_landmark:
                    type: string
                  address_postal_code:
                    type: string
                  address_country:
                    type: string
    responses:
      202:
        description: Batch accepted and queued for processing
        schema:
          type: object
          properties:
            success:
              type: boolean
              example: true
            batch_id:
              type: string
              example: "550e8400-e29b-41d4-a716-446655440000"
            total:
              type: integer
              example: 500
            status:
              type: string
              example: queued
            status_url:
              type: string
              example: "/vendor/address-verification/bulk-submit/550e8400-e29b-41d4-a716-446655440000"
      400:
        description: Validation error
      401:
        description: Unauthorized
    """
    data = request.get_json()
    if not data:
        return jsonify({"success": False, "message": "Request body is required"}), 400

    addresses = data.get("addresses")
    if not isinstance(addresses, list) or len(addresses) == 0:
        return jsonify({"success": False, "message": "'addresses' must be a non-empty array"}), 400

    if len(addresses) > BULK_SUBMIT_MAX:
        return jsonify({
            "success": False,
            "message": f"Batch size {len(addresses)} exceeds the maximum of {BULK_SUBMIT_MAX} addresses per request"
        }), 400

    for idx, addr in enumerate(addresses):
        if not addr.get("customer_reference"):
            return jsonify({
                "success": False,
                "message": f"Item at index {idx} is missing required field 'customer_reference'"
            }), 400

    batch_id = str(uuid.uuid4())
    with _batch_lock:
        _batch_jobs[batch_id] = {
            "batch_id": batch_id,
            "status": "queued",
            "total": len(addresses),
            "submitted_at": datetime.utcnow().isoformat(),
            "succeeded": 0,
            "failed": 0,
            "results": []
        }

    _batch_executor.submit(_process_bulk_job, batch_id, addresses)
    logger.info(f"[Bulk] Batch {batch_id} queued with {len(addresses)} addresses")

    return jsonify({
        "success": True,
        "batch_id": batch_id,
        "total": len(addresses),
        "status": "queued",
        "message": f"Batch of {len(addresses)} addresses queued for processing",
        "status_url": f"/vendor/address-verification/bulk-submit/{batch_id}"
    }), 202


@app.route("/vendor/address-verification/bulk-submit/<batch_id>", methods=["GET"])
@require_api_key
def bulk_submit_status(batch_id: str):
    """Check the status of a bulk submission batch.
    ---
    tags:
      - AVS Integration
    security:
      - ApiKeyAuth: []
      - BearerAuth: []
    parameters:
      - in: path
        name: batch_id
        type: string
        required: true
        description: The batch_id returned by the bulk-submit endpoint
    responses:
      200:
        description: Batch status
        schema:
          type: object
          properties:
            batch_id:
              type: string
            status:
              type: string
              enum: [queued, processing, completed]
            total:
              type: integer
            succeeded:
              type: integer
            failed:
              type: integer
            submitted_at:
              type: string
            completed_at:
              type: string
            results:
              type: array
              items:
                type: object
      404:
        description: Batch not found
      401:
        description: Unauthorized
    """
    with _batch_lock:
        job = _batch_jobs.get(batch_id)

    if not job:
        return jsonify({"found": False, "message": "Batch not found"}), 404

    return jsonify(job), 200


# ==================== AVS BULK API (spec v2.0 Part 3) ====================
# AVS posts up to 5,000 addresses per batch. Every batch and its records are saved
# in one transaction before we acknowledge (spec 3.4). A single worker then creates
# the Shipday orders at a steady pace (Shipday rate-limits bursts), retrying
# failures; results go back per address through the Feedback API (spec 3.6.5),
# exactly like single submissions.

BULK_V2_MAX = 5000
BULK_DISPATCH_GAP_SECONDS = float(os.getenv("BULK_DISPATCH_GAP_SECONDS", 2))
BULK_DISPATCH_MAX_ATTEMPTS = int(os.getenv("BULK_DISPATCH_MAX_ATTEMPTS", 6))
BULK_DISPATCH_ENABLED = os.getenv("BULK_DISPATCH_ENABLED", "true").lower() == "true"
STATUS_MAX_IDS = int(os.getenv("STATUS_MAX_IDS", 500))
_BULK_GUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")


def _utc_iso(value=None) -> str:
    """ISO 8601 UTC 'YYYY-MM-DDTHH:MM:SSZ' from a datetime or SQLite 'YYYY-MM-DD HH:MM:SS' text."""
    if value is None:
        return datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%dT%H:%M:%SZ")
    return str(value).replace(" ", "T")[:19] + "Z"


def _bulk_ack(status_code: int, message: str, data: dict, request_id: str, received: int,
              accepted: int, rejected: int, errors: list) -> dict:
    """Acknowledgement body in the shape of spec 3.4."""
    submitted = data.get("recordCount")
    return {
        "isSuccessful": status_code in (200, 202),
        "statusCode": status_code,
        "message": message,
        "batchReference": data.get("batchReference"),
        "vendorId": data.get("vendorId"),
        "submittedRecordCount": submitted if isinstance(submitted, int) else len(data.get("addresses") or []),
        "receivedRecordCount": received,
        "acceptedRecordCount": accepted,
        "rejectedRecordCount": rejected,
        "isComplete": status_code in (200, 202) and rejected == 0 and accepted == received,
        "requestId": request_id,
        "receivedAt": _utc_iso(),
        "errors": errors,
    }


def _validate_bulk_record(record) -> list:
    """Problems with one bulk record (spec 3.5); empty when it can be accepted."""
    if not isinstance(record, dict):
        return ["Record must be a JSON object."]
    problems = []
    profile = record.get("profileData")
    if not isinstance(profile, dict):
        problems.append("profileData is required and must be an object.")
        profile = {}
    activity_id = str(record.get("activityId") or "").strip()
    if not activity_id:
        problems.append("activityId is required.")
    elif not _BULK_GUID_RE.match(activity_id):
        problems.append("activityId must be a GUID.")
    for field in ("cif", "firstname", "lastname"):
        if not str(profile.get(field) or "").strip():
            problems.append(f"profileData.{field} is required.")
    if not str(record.get("fullAddress") or "").strip():
        problems.append("fullAddress is required.")
    for field, limit in (("latitude", 90), ("longitude", 180)):
        value = record.get(field)
        if value not in (None, ""):
            try:
                if abs(float(value)) > limit:
                    problems.append(f"{field} must be between -{limit} and {limit}.")
            except (TypeError, ValueError):
                problems.append(f"{field} must be a number.")
    return problems


@app.route("/api/v1/address-verifications/bulk", methods=["POST"])
@require_api_key
def bulk_v2_submit():
    """Bulk address submission (AVS spec v2.0 Part 3): up to 5,000 addresses per batch.
    ---
    tags:
      - AVS Integration
    security:
      - ApiKeyAuth: []
      - BearerAuth: []
    parameters:
      - in: body
        name: body
        required: true
        schema:
          type: object
          required: [vendorId, batchReference, recordCount, addresses]
          properties:
            vendorId:
              type: string
              example: "YAMAGUCHI"
            batchReference:
              type: string
              example: "AVS-BATCH-20261106-001"
            recordCount:
              type: integer
              example: 1
            addresses:
              type: array
              maxItems: 5000
              items:
                type: object
                required: [activityId, fullAddress, profileData]
                properties:
                  activityId:
                    type: string
                    example: "3fa85f64-5717-4562-b3fc-2c963f66afa6"
                  profileData:
                    type: object
                    properties:
                      firstname: {type: string}
                      lastname: {type: string}
                      middlename: {type: string}
                      alias: {type: string}
                      email: {type: string}
                      phoneNumber: {type: string}
                      gender: {type: string}
                      cif: {type: string}
                  fullAddress: {type: string}
                  state: {type: string}
                  city: {type: string}
                  lga: {type: string}
                  lcda: {type: string}
                  street: {type: string}
                  town: {type: string}
                  landmark: {type: string}
                  country: {type: string}
                  additionalInformation: {type: string}
                  latitude: {type: string}
                  longitude: {type: string}
    responses:
      202:
        description: New batch saved and accepted (isComplete false if some records were rejected)
      200:
        description: Replay of an already accepted batch (same batchReference and payload); original acknowledgement
      400:
        description: Batch invalid, or every record rejected; nothing was saved
      401:
        description: Unauthorized
      409:
        description: batchReference already used with a different payload
      500:
        description: Batch could not be saved; safe to retry
    """
    data = request.get_json(silent=True)
    request_id = str(uuid.uuid4())
    if not isinstance(data, dict):
        body = _bulk_ack(400, "Request body must be a JSON object.", {}, request_id, 0, 0, 0,
                         [{"message": "Invalid JSON body."}])
        return jsonify(body), 400

    addresses = data.get("addresses")
    count = len(addresses) if isinstance(addresses, list) else 0
    batch_errors = []
    if not str(data.get("vendorId") or "").strip():
        batch_errors.append("vendorId is required.")
    if not str(data.get("batchReference") or "").strip():
        batch_errors.append("batchReference is required.")
    if not isinstance(addresses, list) or not addresses:
        batch_errors.append("addresses must be a non-empty array.")
    elif count > BULK_V2_MAX:
        batch_errors.append(f"A batch may hold at most {BULK_V2_MAX} records; received {count}.")
    if not isinstance(data.get("recordCount"), int) or isinstance(data.get("recordCount"), bool):
        batch_errors.append("recordCount is required and must be an integer.")
    elif data["recordCount"] != count:
        batch_errors.append(f"recordCount ({data['recordCount']}) does not match the number of addresses ({count}).")
    if batch_errors:
        body = _bulk_ack(400, "Bulk submission failed validation.", data, request_id, 0, 0, count,
                         [{"message": m} for m in batch_errors])
        return jsonify(body), 400

    batch_reference = str(data["batchReference"]).strip()
    payload_hash = hashlib.sha256(
        json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")).hexdigest()

    def replay_or_conflict(existing):
        if existing["payload_hash"] == payload_hash:
            ack = json.loads(existing["ack"])
            ack["statusCode"] = 200
            return jsonify(ack), 200
        body = _bulk_ack(409, "batchReference was already used with a different payload.", data,
                         existing["request_id"], 0, 0, count,
                         [{"message": f"batchReference {batch_reference} already exists."}])
        return jsonify(body), 409

    existing = order_cache.get_bulk_batch(batch_reference)
    if existing:
        return replay_or_conflict(existing)

    # Per-record validation; duplicates inside the batch reject every copy
    ids = [str((r or {}).get("activityId") or "").strip() if isinstance(r, dict) else "" for r in addresses]
    seen = {}
    for a in ids:
        if a:
            seen[a] = seen.get(a, 0) + 1
    already_held = order_cache.known_activity_ids([a for a in seen if _BULK_GUID_RE.match(a)])

    errors, accepted = [], []
    for record, activity_id in zip(addresses, ids):
        problems = _validate_bulk_record(record)
        if activity_id and seen.get(activity_id, 0) > 1:
            problems.append("activityId appears more than once in this batch.")
        if activity_id in already_held:
            problems.append("activityId was already received (in an earlier batch or single submission).")
        if problems:
            errors.append({"activityId": activity_id or None, "message": " ".join(problems)})
            continue
        mapped = AVSShipdayIntegration.bulk_record_to_request(record)
        accepted.append({
            "activity_id": activity_id,
            "cif": mapped["cif"],
            "customer_name": mapped["customerName"],
            "address": mapped["address"],
            "request": json.dumps(record, ensure_ascii=False),
        })

    if not accepted:
        body = _bulk_ack(400, "Bulk submission failed validation.", data, request_id, 0, 0, count, errors)
        return jsonify(body), 400

    message = ("Bulk address submission received successfully." if not errors else
               f"Bulk address submission received; {len(errors)} record(s) rejected.")
    ack = _bulk_ack(202, message, data, request_id, count, len(accepted), len(errors), errors)
    try:
        order_cache.create_bulk_batch({
            "batch_reference": batch_reference, "vendor_id": str(data["vendorId"]), "request_id": request_id,
            "payload_hash": payload_hash, "record_count": count, "accepted": len(accepted),
            "rejected": len(errors), "ack": json.dumps(ack),
        }, accepted)
    except sqlite3.IntegrityError:
        # A concurrent identical submission won the race, or an activityId was taken meanwhile
        existing = order_cache.get_bulk_batch(batch_reference)
        if existing:
            return replay_or_conflict(existing)
        logger.error(f"[BulkV2] Batch {batch_reference}: activity ID conflict while saving")
        body = _bulk_ack(409, "An activityId in this batch was received at the same time by another request.",
                         data, request_id, 0, 0, count, [{"message": "Retry the batch."}])
        return jsonify(body), 409
    except Exception as e:
        logger.error(f"[BulkV2] Batch {batch_reference} could not be saved: {e}")
        body = _bulk_ack(500, "Internal vendor processing error; the batch was not saved.", data, request_id,
                         0, 0, count, [{"message": "Batch not saved; safe to retry."}])
        return jsonify(body), 500

    logger.info(f"[BulkV2] Batch {batch_reference} saved: {len(accepted)} accepted, {len(errors)} rejected "
                f"(requestId {request_id})")
    return jsonify(ack), 202


@app.route("/api/v1/address-verifications/bulk/<path:batch_reference>", methods=["GET"])
@require_api_key
def bulk_v2_batch(batch_reference: str):
    """Reconciliation for one bulk batch (spec 3.7): counts and per-record dispatch state.
    ---
    tags:
      - AVS Integration
    security:
      - ApiKeyAuth: []
      - BearerAuth: []
    parameters:
      - in: path
        name: batch_reference
        type: string
        required: true
      - name: records
        in: query
        type: string
        description: "Include records: 'all', or a status (queued, processing, dispatched, error, failed)"
    responses:
      200:
        description: Batch reconciliation
      404:
        description: Unknown batchReference
    """
    batch = order_cache.get_bulk_batch(batch_reference)
    if not batch:
        return jsonify({"found": False, "batchReference": batch_reference}), 404
    counts = order_cache.batch_activity_counts(batch_reference)
    ack = json.loads(batch["ack"])
    ids = [r["activity_id"] for r in order_cache.batch_activities(batch_reference)]
    sent = order_cache.latest_successful_submissions(ids)
    outcomes = {"verified": 0, "failed": 0, "returned": 0}
    for s in sent.values():
        key = {VerificationStatus.SUCCESS.value: "verified", VerificationStatus.FAILED.value: "failed",
               VerificationStatus.RETURNED.value: "returned"}.get(s["verification_status"])
        if key:
            outcomes[key] += 1
    result = {
        "found": True,
        "batchReference": batch_reference,
        "vendorId": batch["vendor_id"],
        "requestId": batch["request_id"],
        "receivedAt": _utc_iso(batch["received_at"]),
        "submittedRecordCount": batch["record_count"],
        "acceptedRecordCount": batch["accepted"],
        "rejectedRecordCount": batch["rejected"],
        "rejected": ack.get("errors", []),
        "dispatch": counts,
        "resultsSentToAvs": dict(outcomes, total=len(sent)),
        "awaitingResult": len(ids) - len(sent),
    }
    which = request.args.get("records")
    if which:
        result["records"] = order_cache.batch_activities(batch_reference, None if which == "all" else [which])
    return jsonify(result)


def _dispatch_bulk_activity(integration, item: dict) -> None:
    """Create the Shipday order for one queued bulk activity and record the outcome."""
    activity_id = item["activity_id"]
    if order_cache.lookup_by_activity_id(activity_id):
        # Already in Shipday (e.g. crash after creation, before marking): don't create twice
        order_cache.mark_activity(activity_id, "dispatched", order_cache.lookup_by_activity_id(activity_id),
                                  count_attempt=False)
        return
    attempt = item["attempts"] + 1
    try:
        order = integration.create_bulk_shipday_order(json.loads(item["request"]))
    except Exception as e:
        order, error = None, str(e)
    else:
        error = None if order else "Shipday did not create the order (see logs)"
    if order:
        order_cache.mark_activity(activity_id, "dispatched", order.get("orderId"))
        return
    if attempt >= BULK_DISPATCH_MAX_ATTEMPTS:
        order_cache.mark_activity(activity_id, "failed", error=error)
        logger.error(f"[BulkV2] Gave up creating Shipday order for {activity_id} after {attempt} attempts")
    else:
        # 1, 4, 9, 16, 25 minutes
        order_cache.mark_activity(activity_id, "error", error=error, retry_in_minutes=attempt * attempt)


def _bulk_dispatch_loop():
    """Keep the bulk lease while alive and work through queued records one at a time."""
    time.sleep(30)
    while True:
        try:
            if order_cache.claim_lease("bulk", 5):
                integration = get_integration()
                while True:
                    order_cache.touch_lease("bulk")
                    item = order_cache.next_bulk_activity()
                    if item:
                        _dispatch_bulk_activity(integration, item)
                        time.sleep(BULK_DISPATCH_GAP_SECONDS)
                    else:
                        time.sleep(15)
        except Exception as e:
            logger.error(f"[BulkV2] Dispatcher error: {e}")
        time.sleep(60)


# ==================== STATUS VERIFICATION (spec v2.0 Part 2.9) ====================

_FINDINGS_FIELDS = ("visitDate", "addressExists", "isResidentialAddress", "isCustomerResidence",
                    "isCustomerKnown", "relationshipWithPersonMet", "nameOfPersonMet", "easeOfLocation",
                    "comments", "additionalComments", "receivedDate", "metOthers", "addressMedia", "reportUrl")
_STAGES = {"queued": "Received", "processing": "Received", "error": "Received", "failed": "Received",
           "dispatched": "Assigned to field team"}


@app.route("/vendor/address-verification/status", methods=["POST"])
@require_api_key
def verification_status_v2():
    """Where addresses stand (AVS spec v2.0 Part 2.9). Read-only.
    ---
    tags:
      - AVS Integration
    security:
      - ApiKeyAuth: []
      - BearerAuth: []
    parameters:
      - in: body
        name: body
        required: true
        schema:
          type: object
          required: [vendorId, requestIds]
          properties:
            vendorId:
              type: string
            requestIds:
              type: array
              description: AVS activityId values (activityIds is accepted as an alias)
              items:
                type: string
    responses:
      200:
        description: One item per known activityId; unknown ones in notFoundRequestIds
      400:
        description: Empty or malformed requestIds, invalid GUID, or too many values
      401:
        description: Unauthorized
    """
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({"statusCode": 400, "status": "error", "message": "Invalid request payload."}), 400
    vendor_id = data.get("vendorId")
    ids = data.get("requestIds", data.get("activityIds"))
    problem = None
    if not str(vendor_id or "").strip():
        problem = "vendorId is required."
    elif not isinstance(ids, list) or not ids:
        problem = "requestIds must be a non-empty array."
    elif len(ids) > STATUS_MAX_IDS:
        problem = f"At most {STATUS_MAX_IDS} requestIds per call."
    else:
        bad = [i for i in ids if not isinstance(i, str) or not _BULK_GUID_RE.match(i.strip())]
        if bad:
            problem = f"Invalid GUID: {bad[0]}"
    if problem:
        return jsonify({"statusCode": 400, "status": "error", "message": problem}), 400

    ids = list(dict.fromkeys(i.strip() for i in ids))
    held = order_cache.activities(ids)
    sent = order_cache.latest_successful_submissions(ids)
    in_shipday = order_cache.order_map_activity_ids(ids)

    items, not_found = [], []
    for activity_id in ids:
        activity = held.get(activity_id)
        result = sent.get(activity_id)
        if not activity and not result and activity_id not in in_shipday:
            not_found.append(activity_id)
            continue
        payload = {}
        if result and result.get("payload"):
            try:
                payload = json.loads(result["payload"])
            except ValueError:
                payload = {}
        item = {
            "activityId": activity_id,
            "customerName": payload.get("customerName") or (activity or {}).get("customer_name") or "",
            "address": payload.get("address") or (activity or {}).get("address") or "",
        }
        if result:
            item.update({
                "verificationStatus": result["verification_status"],
                "verificationStage": "Completed",
                "lastUpdated": _utc_iso(result["submitted_at"]),
            })
            item.update({k: payload[k] for k in _FINDINGS_FIELDS if k in payload})
        else:
            stage = _STAGES.get((activity or {}).get("status"), "Assigned to field team")
            item.update({
                "verificationStatus": VerificationStatus.PENDING.value,
                "verificationStage": stage,
                "lastUpdated": _utc_iso((activity or {}).get("updated_at")) if activity else _utc_iso(),
            })
        items.append(item)

    return jsonify({
        "statusCode": 200,
        "status": "success",
        "message": "Status retrieved successfully.",
        "vendorId": vendor_id,
        "addressVerificationResponses": items,
        "notFoundRequestIds": not_found,
    })


if BULK_DISPATCH_ENABLED and SHIPDAY_API_KEY and AVS_VENDOR_ID and AVS_SUBSCRIPTION_KEY:
    threading.Thread(target=_bulk_dispatch_loop, daemon=True, name="bulk-dispatch").start()


# ==================== UTILITY ENDPOINTS ====================

@app.route("/api/v1/debug/config", methods=["GET"])
@require_api_key
def debug_config():
    """Debug endpoint to check AVS configuration (remove in production).
    ---
    tags:
      - AVS Integration
    security:
      - ApiKeyAuth: []
      - BearerAuth: []
    responses:
      200:
        description: Current configuration
    """
    return jsonify({
        "api_key_set": bool(API_KEY),
        "avs_base_url": AVS_BASE_URL,
        "avs_vendor_id_set": bool(AVS_VENDOR_ID),
        "avs_vendor_id_preview": AVS_VENDOR_ID[:8] + "..." if AVS_VENDOR_ID and len(AVS_VENDOR_ID) > 8 else "not set",
        "avs_subscription_key_set": bool(AVS_SUBSCRIPTION_KEY),
        "avs_subscription_key_preview": AVS_SUBSCRIPTION_KEY[:8] + "..." if AVS_SUBSCRIPTION_KEY and len(AVS_SUBSCRIPTION_KEY) > 8 else "not set",
        "shipday_api_key_set": bool(SHIPDAY_API_KEY),
        "full_avs_endpoint": f"{AVS_BASE_URL}/api/AddressVendor/receive-verification-response"
    })


@app.route("/api/v1/debug/test-shipday", methods=["POST"])
@require_api_key
def test_shipday():
    """Test Shipday order creation directly.
    ---
    tags:
      - AVS Integration
    security:
      - ApiKeyAuth: []
      - BearerAuth: []
    responses:
      200:
        description: Shipday test result
    """
    import requests as req

    try:
        # Test directly with Shipday API
        shipday_api_key = SHIPDAY_API_KEY
        shipday_url = "https://api.shipday.com/orders"

        # Shipday API requires restaurant name for pickup location
        test_payload = {
            "orderNumber": "AVS-TEST-" + datetime.utcnow().strftime("%Y%m%d%H%M%S"),
            "customerName": "Test Customer",
            "customerAddress": "123 Test Street, Lagos, Nigeria",
            "customerPhoneNumber": "08012345678",
            "restaurantName": "AVS Verification HQ",
            "restaurantAddress": "Victoria Island, Lagos, Nigeria",
            "restaurantPhoneNumber": "08000000000"
        }

        # Try multiple auth methods
        results = {}

        # Method 1: Basic auth header
        headers1 = {
            "Authorization": f"Basic {shipday_api_key}",
            "Content-Type": "application/json"
        }
        resp1 = req.post(shipday_url, headers=headers1, json=test_payload, timeout=30)
        results["basic_auth"] = {"status": resp1.status_code, "body": resp1.text[:300]}

        # Method 2: Bearer auth header
        headers2 = {
            "Authorization": f"Bearer {shipday_api_key}",
            "Content-Type": "application/json"
        }
        resp2 = req.post(shipday_url, headers=headers2, json=test_payload, timeout=30)
        results["bearer_auth"] = {"status": resp2.status_code, "body": resp2.text[:300]}

        # Method 3: API key in header
        headers3 = {
            "X-Api-Key": shipday_api_key,
            "Content-Type": "application/json"
        }
        resp3 = req.post(shipday_url, headers=headers3, json=test_payload, timeout=30)
        results["x_api_key"] = {"status": resp3.status_code, "body": resp3.text[:300]}

        return jsonify({
            "shipday_url": shipday_url,
            "shipday_api_key_preview": shipday_api_key[:10] + "..." if shipday_api_key else "NOT SET",
            "results": results
        })
    except Exception as e:
        return jsonify({
            "success": False,
            "error": str(e)
        }), 500


@app.route("/api/v1/debug/test-avs-webhook", methods=["POST"])
@require_api_key
def test_avs_webhook():
    """Test AVS webhook with detailed error reporting."""
    try:
        integration = get_integration()

        test_data = {
            "vendorId": "C165A237-6AD4-4145-9F07-B1A06A60F7D1",
            "addressVerificationResponses": [{
                "activityId": "DEBUG-TEST-" + datetime.utcnow().strftime("%Y%m%d%H%M%S"),
                "customerName": "Debug Test Customer",
                "address": "123 Debug Street, Lagos, Nigeria",
                "visitDate": "2026-01-29T10:00:00Z",
                "additionalComments": "Debug test"
            }]
        }

        # Call the integration method directly
        result = integration.handle_avs_request(test_data)

        return jsonify({
            "test_data": test_data,
            "result": result,
            "integration_shipday_key_preview": integration.shipday_api_key[:10] + "..." if integration.shipday_api_key else "NOT SET"
        })
    except Exception as e:
        import traceback
        return jsonify({
            "error": str(e),
            "traceback": traceback.format_exc()
        }), 500


@app.route("/api/v1/verification-statuses", methods=["GET"])
def get_verification_statuses():
    """Get list of valid verification statuses.
    ---
    tags:
      - AVS Integration
    responses:
      200:
        description: List of verification statuses
    """
    return jsonify({
        "statuses": [
            {"value": status.value, "name": status.name}
            for status in VerificationStatus
        ]
    })


def _fetch_shipday_order_with_retry(integration, order_number: str, attempts: int = 4):
    """Fetch a Shipday order by order number, backing off on 429 rate limits."""
    for attempt in range(attempts):
        status_code, data = integration.fetch_shipday_order(order_number)
        if status_code != 429:
            return data if status_code == 200 else None
        time.sleep(2 ** (attempt + 1))
    return None


def _shipday_visit_date(order: dict) -> str:
    """When the driver actually visited, from a Shipday order lookup (activityLog).

    Used when resending old results so AVS gets the real visit date, not today's.
    Falls back to now if Shipday has no delivery/failed/arrived time.
    """
    log = (order or {}).get("activityLog") or {}
    for key in ("deliveryTime", "failedDeliveryTime", "arrivedTime"):
        value = log.get(key)
        if value:
            return value
    return datetime.utcnow().isoformat() + 'Z'


def _verification_details_from_shipday(order: dict, status: str, photos: list) -> dict:
    """AVS result for a Shipday order (from GET /orders/{orderNumber}).

    status is "success" or "failed". Used by the refire endpoint and the sweep,
    so a resent result always looks the same.
    """
    customer = order.get("customer") or {}
    customer_name = customer.get("name") or ""
    details = {
        "customerName": customer_name,
        "address": customer.get("address") or "",
        "visitDate": _shipday_visit_date(order),
        "reportUrl": order.get("trackingLink") or order.get("trackingUrl") or "https://avs-shipday-production.onrender.com",
        "photos": photos,
    }
    if status == "failed":
        details.update({
            "verificationStatus": VerificationStatus.FAILED.value,
            "comments": AVS_FAILURE_COMMENT,
            "addressExists": False,
            "isResidentialAddress": False,
            "isCustomerResidence": False,
            "isCustomerKnown": False,
            "relationshipWithPersonMet": "Not applicable",
            "nameOfPersonMet": "Not applicable",
            "easeOfLocation": "Hard",
        })
    else:
        details.update({
            "verificationStatus": VerificationStatus.SUCCESS.value,
            "comments": AVS_SUCCESS_COMMENT,
            "addressExists": True,
            "isResidentialAddress": True,
            "isCustomerResidence": True,
            "isCustomerKnown": True,
            "relationshipWithPersonMet": "Self",
            "nameOfPersonMet": customer_name or "Not specified",
            "easeOfLocation": "Medium",
        })
    return details


@app.route("/api/v1/admin/refire-orders", methods=["POST"])
@require_api_key
def refire_orders():
    """Refire AVS submissions for a list of orders by fetching fresh POD photos from Shipday.
    ---
    tags:
      - Admin
    security:
      - ApiKeyAuth: []
      - BearerAuth: []
    parameters:
      - in: body
        name: body
        schema:
          type: object
          required:
            - orders
          properties:
            orders:
              type: array
              items:
                type: object
                properties:
                  order_id:
                    type: integer
                  activity_id:
                    type: string
                  status:
                    type: string
                    enum: [success, failed]
                    description: Overrides the top-level status for this order
            status:
              type: string
              enum: [success, failed]
              default: success
              description: Result to send to AVS for every order
            dry_run:
              type: boolean
              default: false
    responses:
      200:
        description: Refire results per order
    """
    data = request.get_json() or {}
    orders = data.get("orders", [])
    dry_run = data.get("dry_run", False)
    default_status = data.get("status", "success")

    if not orders:
        return jsonify({"error": "No orders provided"}), 400

    try:
        integration = get_integration()
    except Exception as e:
        return jsonify({"error": str(e)}), 500

    results = []
    for idx, item in enumerate(orders):
        order_id = item.get("order_id")
        activity_id = item.get("activity_id")
        status = item.get("status", default_status)

        if not order_id or not activity_id:
            results.append({"order_id": order_id, "activity_id": activity_id, "error": "Missing order_id or activity_id"})
            continue

        if status not in ("success", "failed"):
            results.append({"order_id": order_id, "activity_id": activity_id, "error": f"Invalid status '{status}' (use 'success' or 'failed')"})
            continue

        # Space out Shipday lookups — Shipday returns 429 after ~15 rapid requests
        if idx:
            time.sleep(1)

        try:
            # Fetch using order_number UUID (= activity_id) — numeric IDs return 404 for completed orders
            raw = _fetch_shipday_order_with_retry(integration, str(activity_id))
            if not raw:
                results.append({"order_id": order_id, "activity_id": activity_id, "error": "Could not fetch order from Shipday"})
                continue

            # Shipday returns a list when queried by order number
            fresh_order = raw[0] if isinstance(raw, list) and raw else raw

            photos = _extract_pod_photos_from_shipday_order(fresh_order, label="Refire")
            logger.info(f"[Refire] Order {order_id} — {len(photos)} photo(s) downloaded")

            verification_details = _verification_details_from_shipday(fresh_order, status, photos)

            if dry_run:
                # Build the payload but do not submit — return it in full
                avs_response = integration._build_avs_response(activity_id, {}, verification_details)
                avs_payload = {
                    "vendorId": integration.avs_vendor_id,
                    "addressVerificationResponses": [avs_response]
                }
                results.append({
                    "order_id": order_id,
                    "activity_id": activity_id,
                    "status": status,
                    "pod_count": len(photos),
                    "dry_run": True,
                    "avs_payload": avs_payload
                })
                continue

            logger.info(f"[Refire] Submitting to AVS for activityId: {activity_id} with {len(photos)} photo(s)")
            avs_result = integration.submit_verification_result(
                activity_id=activity_id,
                shipday_order_data={},
                verification_details=verification_details
            )
            logger.info(f"[Refire] AVS result: success={avs_result.get('success')}, status={avs_result.get('status_code')}")

            results.append({
                "order_id": order_id,
                "activity_id": activity_id,
                "status": status,
                "pod_count": len(photos),
                "avs_success": avs_result.get("success"),
                "avs_status_code": avs_result.get("status_code"),
                "avs_response": avs_result.get("response") or avs_result.get("error")
            })

        except Exception as e:
            logger.error(f"[Refire] Error for order {order_id}: {e}")
            results.append({"order_id": order_id, "activity_id": activity_id, "error": str(e)})

    return jsonify({"results": results, "total": len(results)})


@app.route("/api/v1/admin/recent-avs-requests", methods=["GET"])
@require_api_key
def recent_avs_requests():
    """Return the most recent raw request bodies received from AVS (max 20 kept).
    ---
    tags:
      - Admin
    parameters:
      - name: limit
        in: query
        type: integer
        default: 5
    responses:
      200:
        description: Newest raw AVS requests first
    """
    try:
        limit = max(1, min(int(request.args.get("limit", 5)), order_cache.RAW_REQUEST_KEEP))
    except ValueError:
        limit = 5
    rows = order_cache.recent_raw_requests(limit)
    for row in rows:
        try:
            row["body"] = json.loads(row["body"])
        except (TypeError, ValueError):
            pass
    return jsonify({"count": len(rows), "requests": rows})


@app.route("/api/v1/admin/avs-submissions", methods=["GET", "POST"])
@require_api_key
def avs_submissions():
    """Look up what we have sent to AVS (permanent log, kept since this feature was added).
    ---
    tags:
      - Admin
    security:
      - ApiKeyAuth: []
      - BearerAuth: []
    parameters:
      - name: activity_id
        in: query
        type: string
        description: One or more activity IDs, comma separated (GET)
      - name: since
        in: query
        type: string
        description: UTC start, e.g. 2026-12-10 or 2026-12-10 08:00:00
      - name: until
        in: query
        type: string
        description: UTC end
      - name: limit
        in: query
        type: integer
        default: 500
      - in: body
        name: body
        description: (POST) {"activity_ids": [...]} for long lists
        schema:
          type: object
          properties:
            activity_ids:
              type: array
              items:
                type: string
    responses:
      200:
        description: Submissions (newest first) plus which requested IDs have none
    """
    body = (request.get_json(silent=True) or {}) if request.method == "POST" else {}
    ids = body.get("activity_ids") or [a.strip() for a in (request.args.get("activity_id") or "").split(",") if a.strip()]
    try:
        limit = max(1, min(int(request.args.get("limit", body.get("limit", 500))), 5000))
    except ValueError:
        limit = 500
    since = request.args.get("since") or body.get("since")
    until = request.args.get("until") or body.get("until")
    if ids:
        # SQLite caps bound parameters, so look up long ID lists in chunks
        rows = []
        for i in range(0, len(ids), 500):
            rows += order_cache.submissions(ids[i:i + 500], since, until, 5000)
    else:
        rows = order_cache.submissions(None, since, until, limit)
    result = {"count": len(rows), "submissions": rows}
    if ids:
        found = {r["activity_id"] for r in rows}
        succeeded = {r["activity_id"] for r in rows if r["success"]}
        result["never_submitted"] = [a for a in ids if a not in found]
        result["only_failed_attempts"] = [a for a in ids if a in found and a not in succeeded]
    return jsonify(result)


@app.route("/api/v1/admin/refire-all", methods=["POST"])
@require_api_key
def refire_all():
    """Refire all orders stored in the order cache."""
    data = request.get_json() or {}
    dry_run = data.get("dry_run", False)

    all_entries = order_cache.dump_all()
    if not all_entries:
        return jsonify({"error": "No orders found in cache"}), 404

    try:
        integration = get_integration()
    except Exception as e:
        return jsonify({"error": str(e)}), 500

    results = []
    for entry in all_entries:
        order_id = entry["shipday_order_id"]
        activity_id = entry["activity_id"]

        try:
            raw = integration.get_shipday_order(str(activity_id))
            if not raw:
                results.append({"order_id": order_id, "activity_id": activity_id, "error": "Could not fetch order from Shipday"})
                continue

            fresh_order = raw[0] if isinstance(raw, list) and raw else raw
            photos = _extract_pod_photos_from_shipday_order(fresh_order, label="RefireAll")
            logger.info(f"[RefireAll] Order {order_id} — {len(photos)} photo(s) downloaded")

            customer = fresh_order.get("customer") or {}
            customer_name = customer.get("name") or ""
            address = customer.get("address") or ""
            tracking_url = fresh_order.get("trackingLink") or fresh_order.get("trackingUrl") or ""

            # Orders with no POD photos are still pending in Shipday — submit as RETURNED
            if photos:
                verification_details = {
                    "customerName": customer_name,
                    "address": address,
                    "visitDate": _shipday_visit_date(fresh_order),
                    "verificationStatus": VerificationStatus.SUCCESS.value,
                    "comments": AVS_SUCCESS_COMMENT,
                    "reportUrl": tracking_url or "https://avs-shipday-production.onrender.com",
                    "addressExists": True,
                    "isResidentialAddress": True,
                    "isCustomerResidence": True,
                    "isCustomerKnown": True,
                    "relationshipWithPersonMet": "Self",
                    "nameOfPersonMet": customer_name or "Not specified",
                    "easeOfLocation": "Medium",
                    "photos": photos
                }
            else:
                verification_details = {
                    "customerName": customer_name,
                    "address": address,
                    "visitDate": _shipday_visit_date(fresh_order),
                    "verificationStatus": VerificationStatus.RETURNED.value,
                    "comments": "Verification returned - order still pending in Shipday",
                    "reportUrl": tracking_url or "https://avs-shipday-production.onrender.com",
                    "addressExists": False,
                    "isResidentialAddress": False,
                    "isCustomerResidence": False,
                    "isCustomerKnown": False,
                    "relationshipWithPersonMet": "Not applicable",
                    "nameOfPersonMet": "Not applicable",
                    "easeOfLocation": "Hard",
                    "photos": []
                }

            if dry_run:
                avs_response = integration._build_avs_response(activity_id, {}, verification_details)
                avs_payload = {
                    "vendorId": integration.avs_vendor_id,
                    "addressVerificationResponses": [avs_response]
                }
                results.append({
                    "order_id": order_id,
                    "activity_id": activity_id,
                    "pod_count": len(photos),
                    "dry_run": True,
                    "avs_payload": avs_payload
                })
                continue

            logger.info(f"[RefireAll] Submitting to AVS for activityId: {activity_id} with {len(photos)} photo(s)")
            avs_result = integration.submit_verification_result(
                activity_id=activity_id,
                shipday_order_data={},
                verification_details=verification_details
            )
            logger.info(f"[RefireAll] AVS result: success={avs_result.get('success')}, status={avs_result.get('status_code')}")

            results.append({
                "order_id": order_id,
                "activity_id": activity_id,
                "pod_count": len(photos),
                "avs_success": avs_result.get("success"),
                "avs_status_code": avs_result.get("status_code"),
                "avs_response": avs_result.get("response") or avs_result.get("error")
            })

        except Exception as e:
            logger.error(f"[RefireAll] Error for order {order_id}: {e}")
            results.append({"order_id": order_id, "activity_id": activity_id, "error": str(e)})

    return jsonify({"results": results, "total": len(results)})


# ==================== AVS SWEEP ====================
# Safety net for results that never reached AVS: a lost webhook, a restart during
# the 60s POD wait, or AVS answering 5xx. Every SWEEP_INTERVAL_MINUTES one worker
# lists recent Shipday orders and resends those that are delivered/failed but have
# no successful AVS submission in our log.

SWEEP_ENABLED = os.getenv("SWEEP_ENABLED", "true").lower() == "true"
SWEEP_INTERVAL_MINUTES = int(os.getenv("SWEEP_INTERVAL_MINUTES", 30))
SWEEP_LOOKBACK_DAYS = int(os.getenv("SWEEP_LOOKBACK_DAYS", 7))
# Leave fresh orders to the webhook path (60s POD wait + up to 3 AVS attempts)
SWEEP_MIN_AGE_MINUTES = int(os.getenv("SWEEP_MIN_AGE_MINUTES", 60))
# Minimum gap after a failed attempt before the sweep tries that order again
SWEEP_RETRY_GAP_MINUTES = int(os.getenv("SWEEP_RETRY_GAP_MINUTES", 120))
# After this many failed attempts the sweep stops and only reports the order
SWEEP_MAX_FAILED_ATTEMPTS = int(os.getenv("SWEEP_MAX_FAILED_ATTEMPTS", 8))
# The submission log started 2026-12-10 16:22 UTC. Orders finished before then with
# nothing logged were most likely sent already, so they are left alone.
SWEEP_NOT_BEFORE = os.getenv("SWEEP_NOT_BEFORE", "2026-12-10T16:30:00Z")
SWEEP_STATUSES = {"ALREADY_DELIVERED": "success", "FAILED_DELIVERY": "failed"}

_GUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
_sweep_lock = threading.Lock()


def _parse_utc(value) -> Optional[datetime]:
    """Parse '2026-12-11T16:14:36Z' or '2026-12-11 16:14:36' as naive UTC."""
    if not value or not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "").replace("T", " ")[:19])
    except ValueError:
        return None


# Shipday's POST /orders/query allows 5 requests a minute, returns at most 100
# orders per call, and reports the limit as HTTP 400 "rate limit exceeded".
SHIPDAY_QUERY_GAP_SECONDS = 13


def _shipday_rate_limited(code, data) -> bool:
    return code == 429 or (code == 400 and "rate limit" in str(data).lower())


def _query_recent_shipday_orders(integration, lookback_days: int) -> list:
    """All Shipday orders placed in the last lookback_days, 100 per call, paced for the rate limit."""
    now = datetime.utcnow()
    start = (now - timedelta(days=lookback_days)).strftime("%Y-%m-%dT%H:%M:%SZ")
    end = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    orders, cursor, page = [], 1, 100
    while True:
        for attempt in range(4):
            code, data = integration.query_shipday_orders(start, end, None, cursor, cursor + page - 1)
            if not _shipday_rate_limited(code, data):
                break
            logger.info(f"[Sweep] Shipday rate limit at cursor {cursor}; waiting 65s")
            time.sleep(65)
        if code != 200 or not isinstance(data, list):
            raise RuntimeError(f"Shipday order query failed at cursor {cursor}: {code} {str(data)[:200]}")
        orders += data
        if len(data) < page:
            return orders
        cursor += page
        order_cache.touch_sweep()
        time.sleep(SHIPDAY_QUERY_GAP_SECONDS)


def run_avs_sweep(dry_run: bool = False, lookback_days: Optional[int] = None) -> Dict:
    """Find finished Shipday orders with no successful AVS submission and resend them."""
    if not _sweep_lock.acquire(blocking=False):
        return {"skipped": "A sweep is already running in this worker"}
    try:
        integration = get_integration()
        now = datetime.utcnow()
        not_before = _parse_utc(SWEEP_NOT_BEFORE)
        min_done = now - timedelta(minutes=SWEEP_MIN_AGE_MINUTES)
        retry_after = now - timedelta(minutes=SWEEP_RETRY_GAP_MINUTES)

        finished = []
        for o in _query_recent_shipday_orders(integration, lookback_days or SWEEP_LOOKBACK_DAYS):
            status = SWEEP_STATUSES.get(o.get("status"))
            number = o.get("orderNumber") or ""
            done = _parse_utc(o.get("deliveryTime") or o.get("failedDeliveryTime"))
            if status and _GUID_RE.match(number) and done and done <= min_done:
                finished.append({"activity_id": number, "order_id": o.get("orderId"),
                                 "status": status, "finished_at": done.isoformat() + "Z"})

        summary = order_cache.submission_summary([f["activity_id"] for f in finished])
        report = {"dry_run": dry_run, "finished_orders": len(finished), "already_sent": 0,
                  "before_log_skipped": 0, "to_send": [], "sent": [], "failed": [],
                  "waiting_retry": [], "gave_up": []}
        for f in finished:
            info = summary.get(f["activity_id"])
            if info is None:
                if not_before and _parse_utc(f["finished_at"]) < not_before:
                    report["before_log_skipped"] += 1
                    continue
            elif info["succeeded"]:
                report["already_sent"] += 1
                continue
            else:
                f = dict(f, failed_attempts=info["failed_attempts"], last_attempt=info["last_attempt"])
                if info["failed_attempts"] >= SWEEP_MAX_FAILED_ATTEMPTS:
                    report["gave_up"].append(f)
                    continue
                last = _parse_utc(info["last_attempt"])
                if last and last > retry_after:
                    report["waiting_retry"].append(f)
                    continue
            report["to_send"].append(f)

        if not dry_run:
            for idx, f in enumerate(report["to_send"]):
                order_cache.touch_sweep()
                if idx:
                    time.sleep(1)  # Shipday rate limit
                entry = {"activity_id": f["activity_id"], "order_id": f["order_id"], "status": f["status"]}
                try:
                    raw = _fetch_shipday_order_with_retry(integration, f["activity_id"])
                    order = raw[0] if isinstance(raw, list) and raw else raw
                    if not order:
                        report["failed"].append(dict(entry, error="Could not fetch order from Shipday"))
                        continue
                    photos = _extract_pod_photos_from_shipday_order(order, label="Sweep")
                    details = _verification_details_from_shipday(order, f["status"], photos)
                    result = integration.submit_verification_result(
                        activity_id=f["activity_id"], shipday_order_data={},
                        verification_details=details, max_attempts=1)
                    entry.update(pod_count=len(photos), avs_status_code=result.get("status_code"))
                    if result.get("success"):
                        report["sent"].append(entry)
                    else:
                        entry["avs_response"] = str(result.get("error") or result.get("message") or "")[:300]
                        report["failed"].append(entry)
                except Exception as e:
                    report["failed"].append(dict(entry, error=str(e)))
            order_cache.touch_sweep()

        logger.info(f"[Sweep] dry_run={dry_run} finished={report['finished_orders']} "
                    f"already_sent={report['already_sent']} to_send={len(report['to_send'])} "
                    f"sent={len(report['sent'])} failed={len(report['failed'])} "
                    f"waiting_retry={len(report['waiting_retry'])} gave_up={len(report['gave_up'])}")
        for f in report["gave_up"]:
            logger.warning(f"[Sweep] Gave up on {f['activity_id']} after {f['failed_attempts']} failed AVS attempts")
        order_cache.save_sweep_report(json.dumps(report))
        return report
    except Exception as e:
        logger.error(f"[Sweep] Run failed: {e}")
        order_cache.save_sweep_report(json.dumps({"dry_run": dry_run, "error": str(e)}))
        raise
    finally:
        _sweep_lock.release()


def _sweep_loop():
    time.sleep(120)  # let the service finish starting
    while True:
        try:
            if order_cache.claim_sweep(SWEEP_INTERVAL_MINUTES):
                run_avs_sweep()
        except Exception:
            pass  # already logged and saved as a report
        time.sleep(60)


@app.route("/api/v1/admin/sweep", methods=["GET", "POST"])
@require_api_key
def admin_sweep():
    """Find finished Shipday orders that never reached AVS (POST starts a check, GET shows reports).
    ---
    tags:
      - Admin
    security:
      - ApiKeyAuth: []
      - BearerAuth: []
    parameters:
      - name: limit
        in: query
        type: integer
        default: 1
        description: (GET) How many recent sweep reports to return, newest first
      - in: body
        name: body
        schema:
          type: object
          properties:
            dry_run:
              type: boolean
              default: true
              description: (POST) Only report what would be sent; false resends them
            lookback_days:
              type: integer
              description: (POST) Days of Shipday orders to check (default SWEEP_LOOKBACK_DAYS)
    responses:
      200:
        description: (GET) Recent sweep reports
      202:
        description: (POST) Sweep started in the background; GET this endpoint for the report
      409:
        description: (POST) A sweep ran or is running in the last 5 minutes
    """
    if request.method == "GET":
        try:
            limit = max(1, min(int(request.args.get("limit", 1)), order_cache.SWEEP_REPORT_KEEP))
        except ValueError:
            limit = 1
        rows = order_cache.recent_sweep_reports(limit)
        for row in rows:
            try:
                row["report"] = json.loads(row["report"])
            except (TypeError, ValueError):
                pass
        return jsonify({"count": len(rows), "reports": rows})

    data = request.get_json(silent=True) or {}
    dry_run = data.get("dry_run", True) is not False
    try:
        lookback = int(data["lookback_days"]) if data.get("lookback_days") else None
    except (TypeError, ValueError):
        return jsonify({"error": "lookback_days must be a number"}), 400
    # Paging Shipday takes minutes (5 queries/min), so even a dry run goes to the background
    if not order_cache.claim_sweep(5):
        return jsonify({"error": "A sweep ran or is running in the last 5 minutes; try again later"}), 409
    threading.Thread(target=run_avs_sweep, kwargs={"dry_run": dry_run, "lookback_days": lookback},
                     daemon=True).start()
    return jsonify({"started": True, "dry_run": dry_run,
                    "message": "Running in the background; GET /api/v1/admin/sweep for the report"}), 202

if SWEEP_ENABLED and SHIPDAY_API_KEY and AVS_VENDOR_ID and AVS_SUBSCRIPTION_KEY:
    threading.Thread(target=_sweep_loop, daemon=True, name="avs-sweep").start()


@app.route("/api/v1/media-types", methods=["GET"])
def get_media_types():
    """Get list of valid media types.
    ---
    tags:
      - AVS Integration
    responses:
      200:
        description: List of media types
    """
    return jsonify({
        "mediaTypes": [
            {"value": media_type.value, "name": media_type.name}
            for media_type in MediaType
        ]
    })


if __name__ == "__main__":
    port = int(os.getenv("PORT", 5000))
    debug = os.getenv("FLASK_DEBUG", "false").lower() == "true"

    logger.info(f"Starting AVS-Shipday Integration Service v2.0.0 on port {port}")
    app.run(host="0.0.0.0", port=port, debug=debug)
